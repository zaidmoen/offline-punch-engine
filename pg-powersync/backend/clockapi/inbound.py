"""Adapter for the existing "Offline Clocks Sync SQS" -> "Offline Clock Sync" path.

Today Offline Clock Sync consumes that queue (fed by employee-clock-dynamo-trigger and
employee-clock-forecast-dynamo-trigger) and writes into AppSync ("update forecast clocks"). With PowerSync, the
same consumer writes into PostgreSQL instead; PowerSync then streams the rows to the right location's devices.
The upstream Lambdas, the queue and LPM are unchanged.

Message codes:
  OFFLINE-CLOCK-SYNC-001, CORE_084   shapes visible in the diagram (brand offline_settings)
  EMPLOYEE-UPSERT                    ASSUMED code; body shape from the diagram ({user_id, employee_id, entries[brand_id]})
  FORECAST-CLOCK-UPSERT              ASSUMED code and shape (the forecast payload is not in the diagram)
  ACTUAL-CLOCK-UPSERT                ASSUMED code and shape (LPM-side edits of actual clocks)
Assumed shapes are placeholders to be replaced by the real payloads; see docs/postgres-powersync/assumptions.md.

Loop prevention: changes arriving FROM LPM are never written to the outbox, so they are not echoed back to
"Lpm Updates". Stale messages are ignored by comparing the upstream `version` (answers the diagram's question
"how do we detect the updated fields?": by version, then only changed columns are written).
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

from .db import Database

log = logging.getLogger("clockapi.inbound")


class UnknownMessage(ValueError):
    pass


def _location_tenant(conn, brand_id: str, group_id=None) -> str | None:
    """Tenant of a brand. Brand ids are unique only within a tenant, so a message that omits group_id is applied
    only when the brand id is unambiguous; otherwise it is ignored rather than guessed."""
    if group_id:
        row = conn.execute("SELECT tenant_id FROM locations WHERE tenant_id=%s AND id=%s",
                           (str(group_id), str(brand_id))).fetchone()
        return row["tenant_id"] if row else None
    rows = conn.execute("SELECT tenant_id FROM locations WHERE id=%s LIMIT 2", (str(brand_id),)).fetchall()
    return rows[0]["tenant_id"] if len(rows) == 1 else None


def apply_message(db: Database, message_id: str, body: dict) -> str:
    """Apply one upstream message idempotently. Returns APPLIED, DUPLICATE, STALE or IGNORED."""
    code = body.get("code")
    data = body.get("data") or {}
    with db.connection() as conn, conn.transaction():
        if not conn.execute("INSERT INTO inbound_messages(message_id, code) VALUES (%s,%s) ON CONFLICT DO NOTHING "
                            "RETURNING message_id", (message_id, code or "?")).fetchone():
            return "DUPLICATE"
        if code in ("OFFLINE-CLOCK-SYNC-001", "CORE_084"):
            s = data.get("offline_settings") or {}
            tenant = str(data.get("group_id") or _location_tenant(conn, data["brand_id"]) or "")
            if not tenant:
                return "IGNORED"
            conn.execute(
                "INSERT INTO locations(id, tenant_id, name, offline_enabled, offline_start_date) VALUES (%s,%s,%s,%s,%s) "
                "ON CONFLICT (tenant_id, id) DO UPDATE SET offline_enabled = EXCLUDED.offline_enabled, "
                "offline_start_date = EXCLUDED.offline_start_date, updated_at = now() "
                "WHERE locations.tenant_id = EXCLUDED.tenant_id",
                (str(data["brand_id"]), tenant, str(data["brand_id"]), s.get("status") == "ACTIVE", s.get("start_date")))
            return "APPLIED"
        if code == "EMPLOYEE-UPSERT":
            applied = 0
            for entry in data.get("entries", []):
                brand = str(entry["brand_id"])
                tenant = _location_tenant(conn, brand, entry.get("group_id") or data.get("group_id"))
                if not tenant:
                    continue  # brand not offline-enabled here: nothing to sync
                emp = str(data["employee_id"])
                conn.execute(
                    "INSERT INTO employees(id, tenant_id, location_id, employee_id, user_id, display_name, position, status) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (tenant_id, location_id, employee_id) DO UPDATE SET "
                    "user_id = EXCLUDED.user_id, display_name = EXCLUDED.display_name, position = EXCLUDED.position, "
                    "status = EXCLUDED.status, updated_at = now()",
                    (f"{tenant}:{brand}:{emp}", tenant, brand, emp, str(data.get("user_id") or ""),
                     data.get("display_name") or emp, entry.get("position"), entry.get("status", "active")))
                applied += 1
            return "APPLIED" if applied else "IGNORED"
        if code == "FORECAST-CLOCK-UPSERT":
            brand = str(data["brand_id"])
            tenant = _location_tenant(conn, brand, data.get("group_id"))
            if not tenant:
                return "IGNORED"
            row = conn.execute(
                "INSERT INTO forecast_clocks(id, tenant_id, location_id, employee_id, shift_id, position, scheduled_start, "
                "scheduled_end, source_version) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (id) DO UPDATE SET employee_id = EXCLUDED.employee_id, position = EXCLUDED.position, "
                "scheduled_start = EXCLUDED.scheduled_start, scheduled_end = EXCLUDED.scheduled_end, "
                "source_version = EXCLUDED.source_version, updated_at = now() "
                "WHERE forecast_clocks.source_version < EXCLUDED.source_version RETURNING id",
                (f"{tenant}:{brand}:{data['shift_id']}", tenant, brand, str(data["employee_id"]), str(data["shift_id"]),
                 data.get("position"), datetime.fromisoformat(data["scheduled_start"]),
                 datetime.fromisoformat(data["scheduled_end"]), int(data["version"]))).fetchone()
            return "APPLIED" if row else "STALE"
        if code == "ACTUAL-CLOCK-UPSERT":
            brand = str(data["brand_id"])
            tenant = _location_tenant(conn, brand, data.get("group_id"))
            if not tenant:
                return "IGNORED"
            cin = datetime.fromisoformat(data["clock_in"]) if data.get("clock_in") else None
            cout = datetime.fromisoformat(data["clock_out"]) if data.get("clock_out") else None
            status = "CLOSED" if cout else "OPEN"
            if status == "OPEN" and conn.execute(
                    "SELECT 1 FROM actual_clocks WHERE tenant_id=%s AND location_id=%s AND employee_id=%s "
                    "AND status='OPEN' AND id <> %s", (tenant, brand, str(data["employee_id"]), str(data["clock_id"]))).fetchone():
                status = "NEEDS_REVIEW"
            row = conn.execute(
                "INSERT INTO actual_clocks(id, tenant_id, location_id, employee_id, shift_id, clock_in, clock_out, "
                "clock_in_source, clock_out_source, status, source_version) VALUES (%s,%s,%s,%s,%s,%s,%s,'LPM',%s,%s,%s) "
                "ON CONFLICT (id) DO UPDATE SET clock_in = EXCLUDED.clock_in, clock_out = EXCLUDED.clock_out, "
                "clock_in_source = 'LPM', clock_out_source = EXCLUDED.clock_out_source, status = EXCLUDED.status, "
                "shift_id = coalesce(EXCLUDED.shift_id, actual_clocks.shift_id), source_version = EXCLUDED.source_version, "
                "version = actual_clocks.version + 1, updated_at = now() "
                "WHERE actual_clocks.source_version < EXCLUDED.source_version AND actual_clocks.tenant_id = EXCLUDED.tenant_id "
                "RETURNING id",
                (str(data["clock_id"]), tenant, brand, str(data["employee_id"]), data.get("shift_id"), cin, cout,
                 "LPM" if cout else None, status, int(data["version"]))).fetchone()
            return "APPLIED" if row else "STALE"  # no outbox row: never echoed back to LPM
    raise UnknownMessage(code)


def consume_sqs(db: Database, queue_url: str, client=None, max_batches: int | None = None, wait_seconds: int = 10) -> int:
    """Long-poll the existing queue; delete a message only after its PostgreSQL transaction committed."""
    import boto3
    sqs = client or boto3.client("sqs")
    handled, batches = 0, 0
    while max_batches is None or batches < max_batches:
        batches += 1
        msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=wait_seconds).get("Messages", [])
        for m in msgs:
            try:
                apply_message(db, m["MessageId"], json.loads(m["Body"]))
            except UnknownMessage as exc:
                log.warning("unknown message code %s; left for the DLQ redrive policy", exc)
                continue
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
            handled += 1
    return handled
