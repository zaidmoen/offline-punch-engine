"""DynamoDB Streams -> PostgreSQL projection (Option B bridge).

Guarantees (verified in tests/test_projection.py):
* Idempotent: a punch row is keyed by punch_id and also unique on (tenant, location, rev);
  re-delivery of the same stream record is a no-op.
* Order-independent: journal items are immutable and carry their DynamoDB-assigned revision, so
  applying them in any order converges to the same table. `projection_watermarks.contiguous_rev`
  tells readers how far the projection is gap-free.
* Checkpoint atomicity (local runner): projected rows and the shard checkpoint commit in one
  PostgreSQL transaction, so a crash replays at most the uncommitted page.
* Poison events (unknown schema version, malformed image, conflicting duplicate) are parked in
  cdc_dead_letters inside the same transaction and the stream keeps moving; nothing is dropped
  silently and the authoritative item remains in DynamoDB for re-projection.
* Transient failures (PostgreSQL unavailable) raise; nothing is committed; the caller retries.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any
from collections.abc import Iterable

import psycopg
from psycopg.types.json import Jsonb

from .store import dec

log = logging.getLogger("punchclock.projection")
SUPPORTED_SCHEMA_VERSIONS = {1}


class PoisonEvent(Exception):
    """Deterministic failure: retrying the same record can never succeed."""


INSERT_SQL = """
INSERT INTO punches(id,tenant_id,org_id,location_id,rev,op_id,employee_id,device_id,punch_type,
                    device_time,effective_time,server_time,flags,schema_version)
VALUES (%(punch_id)s,%(tenant_id)s,%(org_id)s,%(location_id)s,%(rev)s,%(op_id)s,%(employee_id)s,%(device_id)s,
        %(punch_type)s,%(device_time)s,%(effective_time)s,%(server_time)s,%(flags)s,%(schema_version)s)
ON CONFLICT DO NOTHING
RETURNING id
"""


class Projector:
    def __init__(self, dsn: str):
        self.dsn = dsn

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn, connect_timeout=3)

    def init_schema(self) -> None:
        path = os.path.join(os.path.dirname(__file__), "..", "sql", "projection.sql")
        with self.connect() as conn, open(path, encoding="utf-8") as f:
            conn.execute(f.read())

    # ------------------------------------------------------------------ core
    def project_item(self, conn: psycopg.Connection, item: dict) -> tuple[str, str] | None:
        """Project one decoded DynamoDB item. Returns the touched scope, or None if not a punch."""
        if item.get("kind") != "punch":
            return None
        version = item.get("schema_version")
        if version not in SUPPORTED_SCHEMA_VERSIONS:
            raise PoisonEvent(f"unsupported schema_version {version!r}")
        try:
            row = {k: item[k] for k in ("punch_id", "tenant_id", "org_id", "location_id", "rev", "op_id",
                                        "employee_id", "device_id", "punch_type", "device_time",
                                        "effective_time", "server_time")}
        except KeyError as exc:
            raise PoisonEvent(f"missing attribute {exc}") from exc
        row["flags"] = json.dumps(list(item.get("flags") or []))
        row["schema_version"] = version
        inserted = conn.execute(INSERT_SQL, row).fetchone()
        if not inserted:  # duplicate delivery: must be byte-identical in its identity fields
            existing = conn.execute("SELECT tenant_id,location_id,rev,id FROM punches WHERE id=%s OR "
                                    "(tenant_id=%s AND location_id=%s AND rev=%s)",
                                    (row["punch_id"], row["tenant_id"], row["location_id"], row["rev"])).fetchall()
            if any(e != (row["tenant_id"], row["location_id"], row["rev"], row["punch_id"]) for e in existing):
                raise PoisonEvent("conflicting duplicate for punch id or revision")
        return row["tenant_id"], row["location_id"]

    def advance_watermarks(self, conn: psycopg.Connection, scopes: Iterable[tuple[str, str]]) -> None:
        for tenant, location in sorted(set(scopes)):
            conn.execute("INSERT INTO projection_watermarks(tenant_id,location_id) VALUES (%s,%s) "
                         "ON CONFLICT DO NOTHING", (tenant, location))
            current, = conn.execute("SELECT contiguous_rev FROM projection_watermarks WHERE tenant_id=%s AND "
                                    "location_id=%s FOR UPDATE", (tenant, location)).fetchone()
            nxt = conn.execute(
                """SELECT min(p.rev) FROM punches p WHERE p.tenant_id=%(t)s AND p.location_id=%(l)s AND p.rev>%(c)s
                   AND NOT EXISTS (SELECT 1 FROM punches q WHERE q.tenant_id=%(t)s AND q.location_id=%(l)s
                                   AND q.rev=p.rev+1)""", {"t": tenant, "l": location, "c": current}).fetchone()[0]
            has_next = conn.execute("SELECT 1 FROM punches WHERE tenant_id=%s AND location_id=%s AND rev=%s",
                                    (tenant, location, current + 1)).fetchone()
            contiguous = nxt if (has_next and nxt) else current
            conn.execute("""UPDATE projection_watermarks SET contiguous_rev=%s,
                            max_rev=(SELECT COALESCE(max(rev),0) FROM punches WHERE tenant_id=%s AND location_id=%s),
                            updated_at=now() WHERE tenant_id=%s AND location_id=%s""",
                         (contiguous, tenant, location, tenant, location))

    def apply_stream_records(self, records: list[dict], shard_id: str, stream_arn: str | None = None,
                             conn: psycopg.Connection | None = None) -> int:
        """Apply one page of stream records atomically (rows + dead letters + checkpoint)."""
        own = conn is None
        conn = conn or self.connect()
        try:
            with conn.transaction():
                scopes, applied, last = [], 0, None
                for record in records:
                    seq = record["dynamodb"]["SequenceNumber"]
                    last = record
                    try:
                        with conn.transaction():  # savepoint: a poison record must not abort the page
                            scope = self.apply_stream_record(conn, record)
                            if scope:
                                scopes.append(scope)
                            applied += 1
                    except PoisonEvent as exc:
                        log.error("parking poison stream record %s: %s", seq, exc)
                        conn.execute("INSERT INTO cdc_dead_letters(shard_id,sequence_number,payload,error) "
                                     "VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                                     (shard_id, seq, Jsonb(_jsonable(record)), str(exc)))
                self.advance_watermarks(conn, scopes)
                if last is not None:
                    created = last["dynamodb"].get("ApproximateCreationDateTime")
                    if isinstance(created, (int, float)):
                        created = datetime.fromtimestamp(created, timezone.utc)
                    conn.execute("""INSERT INTO cdc_progress(shard_id,last_sequence_number,last_approx_created_at,
                                    last_applied_at,records_applied) VALUES (%s,%s,%s,now(),%s)
                                    ON CONFLICT (shard_id) DO UPDATE SET last_sequence_number=excluded.last_sequence_number,
                                    last_approx_created_at=excluded.last_approx_created_at,last_applied_at=now(),
                                    records_applied=cdc_progress.records_applied+excluded.records_applied""",
                                 (shard_id, last["dynamodb"]["SequenceNumber"], created, len(records)))
                    if stream_arn:
                        self.save_checkpoint(conn, stream_arn, shard_id, last["dynamodb"]["SequenceNumber"])
                return applied
        finally:
            if own:
                conn.close()

    def apply_stream_record(self, conn: psycopg.Connection, record: dict) -> tuple[str, str] | None:
        event = record.get("eventName")
        if event == "REMOVE":
            keys = record.get("dynamodb", {}).get("Keys", {})
            if str(keys.get("sk", {}).get("S", "")).startswith("REV#"):
                raise PoisonEvent("journal items are append-only; REMOVE of a punch is an integrity violation")
            return None
        if event not in ("INSERT", "MODIFY"):
            raise PoisonEvent(f"unknown stream event {event!r}")
        image = record.get("dynamodb", {}).get("NewImage")
        if not image:
            raise PoisonEvent("stream view must include NEW_IMAGE")
        try:
            item = dec(image)
        except Exception as exc:  # malformed attribute value
            raise PoisonEvent(f"undecodable image: {exc}") from exc
        if event == "MODIFY" and item.get("kind") == "punch":
            raise PoisonEvent("journal items are immutable; MODIFY of a punch is an integrity violation")
        return self.project_item(conn, item)

    def project_items(self, items: Iterable[dict], batch: int = 200) -> int:
        """Backfill / repair path: project items read directly from DynamoDB."""
        count, buf = 0, []
        for item in items:
            buf.append(item)
            if len(buf) >= batch:
                count += self._project_batch(buf)
                buf = []
        if buf:
            count += self._project_batch(buf)
        return count

    def _project_batch(self, items: list[dict]) -> int:
        with self.connect() as conn, conn.transaction():
            scopes = [s for s in (self.project_item(conn, i) for i in items) if s]
            self.advance_watermarks(conn, scopes)
            return len(scopes)

    # ------------------------------------------------------------------ checkpoints
    @staticmethod
    def save_checkpoint(conn, stream_arn: str, shard_id: str, seq: str | None, closed: bool = False) -> None:
        conn.execute("""INSERT INTO cdc_checkpoints(stream_arn,shard_id,sequence_number,closed) VALUES (%s,%s,%s,%s)
                        ON CONFLICT (stream_arn,shard_id) DO UPDATE SET
                        sequence_number=COALESCE(excluded.sequence_number,cdc_checkpoints.sequence_number),
                        closed=excluded.closed OR cdc_checkpoints.closed, updated_at=now()""",
                     (stream_arn, shard_id, seq, closed))

    def checkpoints(self, stream_arn: str) -> dict[str, tuple[str | None, bool]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT shard_id,sequence_number,closed FROM cdc_checkpoints WHERE stream_arn=%s",
                                (stream_arn,)).fetchall()
        return {r[0]: (r[1], r[2]) for r in rows}

    def reset_checkpoints(self, stream_arn: str | None = None) -> None:
        """Replay: the next runner start reads every retained record again (idempotent)."""
        with self.connect() as conn:
            if stream_arn:
                conn.execute("DELETE FROM cdc_checkpoints WHERE stream_arn=%s", (stream_arn,))
            else:
                conn.execute("DELETE FROM cdc_checkpoints")

    def truncate(self) -> None:
        """Projection recovery drill: drop everything derived. DynamoDB is untouched."""
        with self.connect() as conn:
            conn.execute("TRUNCATE punches, projection_watermarks, cdc_checkpoints, cdc_progress, cdc_dead_letters")

    def is_projected(self, punch_ids: list[str]) -> set[str]:
        if not punch_ids:
            return set()
        with self.connect() as conn:
            return {r[0] for r in conn.execute("SELECT id FROM punches WHERE id = ANY(%s)", (punch_ids,)).fetchall()}


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_jsonable(v) for v in value]
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, "as_integer_ratio") and not isinstance(value, (int, float, bool)):
        return str(value)
    return value


def lambda_handler(event: dict, context: Any) -> dict:
    """AWS Lambda entry point (DynamoDB Streams event source mapping).

    Configure the mapping with FunctionResponseTypes=[ReportBatchItemFailures],
    StartingPosition=TRIM_HORIZON, BisectBatchOnFunctionError=true, MaximumRetryAttempts and an
    on-failure destination. Records are applied in order; on the first transient failure the
    sequence number is reported so Lambda retries from there (at-least-once; idempotent here).
    """
    projector = Projector(os.environ["PROJECTION_DSN"])
    with projector.connect() as conn:
        for record in event.get("Records", []):
            try:
                shard = record.get("eventSourceARN", "lambda").rsplit("/", 1)[-1]
                projector.apply_stream_records([record], shard, conn=conn)
            except Exception:
                log.exception("projection failed; reporting batch item failure")
                return {"batchItemFailures": [{"itemIdentifier": record["dynamodb"]["SequenceNumber"]}]}
    return {"batchItemFailures": []}
