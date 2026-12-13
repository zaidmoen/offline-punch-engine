"""DynamoDB access: the single authoritative store.

Single-table layout (pk / sk):
  TENANT#t          LOC#l          location directory (org_id, status)
  TENANT#t          EMP#e          employee directory (locations, status)
  TENANT#t          EMPSTATE#e     derived IN/OUT state used for anomaly flags (versioned)
  TENANT#t          DEVICE#d       device (location, kind, status, last_seq)
  ENROLL#hash       ENROLL         single-use enrollment code (hash only)
  SESSION#sid       SESSION        refresh-token family (hashes only), revocation flag
  FEED#t#l          #META          per-location revision counter
  FEED#t#l          REV#000..n     immutable punch journal, gap-free per location
  OP#t#op_id        OP             idempotency record (request hash + result)
  PUNCH#t#punch_id  PUNCH          punch-id uniqueness guard

Every accepted punch is one TransactWriteItems call writing op, guard, counter, journal,
employee state and device sequence together, so a business effect is either fully present
or absent. The journal is append-only: no code path updates or deletes a REV# item.
"""
from __future__ import annotations

import random
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Protocol
from collections.abc import Callable

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import ValidationError

from .authorization import PunchAuthorizer
from .config import Settings
from .domain import (EmployeeState, Identity, PushOp, decide, iso, op_hash)
from .errors import BackendUnavailable, classify

_ser, _de = TypeSerializer(), TypeDeserializer()
REV_WIDTH = 12


class Unauthorized(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def enc(item: dict) -> dict:
    return {k: _ser.serialize(v) for k, v in item.items() if v is not None}


def dec(item: dict | None) -> dict | None:
    if item is None:
        return None
    return {k: _plain(_de.deserialize(v)) for k, v in item.items()}


def _plain(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, set)):
        return [_plain(v) for v in value]
    return value


def rev_key(rev: int) -> str:
    return "REV#" + str(rev).zfill(REV_WIDTH)


def feed_pk(tenant: str, location: str) -> str:
    return f"FEED#{tenant}#{location}"


def cancellation_codes(exc: ClientError) -> list[str]:
    reasons = exc.response.get("CancellationReasons")
    if reasons:
        return [r.get("Code", "None") for r in reasons]
    match = re.search(r"\[(.*)\]", exc.response.get("Error", {}).get("Message", ""))
    return [c.strip() for c in match.group(1).split(",")] if match else []


@dataclass(frozen=True)
class ContentionPolicy:
    """Server-side retries when another writer moved the location counter or employee state."""
    max_attempts: int = 8
    base_seconds: float = 0.01
    cap_seconds: float = 0.25

    def delay(self, attempt: int) -> float:
        return random.uniform(0, min(self.cap_seconds, self.base_seconds * 2 ** attempt))


class StoreObserver(Protocol):
    def contention_retry(self) -> None: ...


class Store:
    """DynamoDB adapter for the PunchJournal and Directory ports."""

    def __init__(self, settings: Settings, client=None, clock: Callable[[], datetime] | None = None,
                 authorizer: PunchAuthorizer | None = None, contention: ContentionPolicy | None = None,
                 observer: StoreObserver | None = None, batch_reads: bool = True):
        self.s = settings
        self.db = client or boto3.client(
            "dynamodb", endpoint_url=settings.dynamodb_endpoint,
            config=Config(retries={"max_attempts": 3, "mode": "standard"}, connect_timeout=3, read_timeout=10))
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.authorizer = authorizer or PunchAuthorizer(self)
        self.contention = contention or ContentionPolicy()
        self.observer = observer
        # One BatchGetItem for the op record, employee, feed counter and employee state instead of
        # four sequential GetItems (same consistent reads, fewer round trips). See ADR-007.
        self.batch_reads = batch_reads
        # Test hook: called before each transaction attempt (fault injection).
        self.before_transact: Callable[[list], None] | None = None

    # ---------------------------------------------------------------- infrastructure
    def create_table(self) -> str:
        names = self.db.list_tables()["TableNames"]
        if self.s.table not in names:
            self.db.create_table(
                TableName=self.s.table,
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                                      {"AttributeName": "sk", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
                StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"})
            self.db.get_waiter("table_exists").wait(TableName=self.s.table)
        return self.db.describe_table(TableName=self.s.table)["Table"]["LatestStreamArn"]

    def get(self, pk: str, sk: str) -> dict | None:
        return dec(self.db.get_item(TableName=self.s.table, Key=enc({"pk": pk, "sk": sk}),
                                    ConsistentRead=True).get("Item"))

    def get_many(self, keys: list[tuple[str, str]]) -> dict[tuple[str, str], dict | None]:
        """Strongly consistent BatchGetItem; retries unprocessed keys, then reports the store as throttled."""
        out: dict[tuple[str, str], dict | None] = {k: None for k in keys}
        request: dict[str, Any] = {self.s.table: {"Keys": [enc({"pk": pk, "sk": sk}) for pk, sk in dict.fromkeys(keys)],
                                                  "ConsistentRead": True}}
        for attempt in range(6):
            resp = self.db.batch_get_item(RequestItems=request)
            for item in resp.get("Responses", {}).get(self.s.table, []):
                d = dec(item)
                out[(d["pk"], d["sk"])] = d
            request = resp.get("UnprocessedKeys") or {}
            if not request:
                return out
            time.sleep(self.contention.delay(attempt))
        raise BackendUnavailable("throttled", retry_after_seconds=1)

    def put(self, item: dict, condition: str | None = None) -> None:
        args: dict[str, Any] = {"TableName": self.s.table, "Item": enc(item)}
        if condition:
            args["ConditionExpression"] = condition
        self.db.put_item(**args)

    # ---------------------------------------------------------------- directory (seeded by admin)
    def upsert_location(self, tenant: str, org: str, location: str) -> None:
        self.put({"pk": f"TENANT#{tenant}", "sk": f"LOC#{location}", "kind": "location",
                  "tenant_id": tenant, "org_id": org, "location_id": location, "status": "active"})

    def upsert_employee(self, tenant: str, employee: str, locations: list[str], status: str = "active") -> None:
        self.put({"pk": f"TENANT#{tenant}", "sk": f"EMP#{employee}", "kind": "employee", "tenant_id": tenant,
                  "employee_id": employee, "locations": sorted(locations), "status": status})

    def employee(self, tenant: str, employee: str) -> dict | None:
        return self.get(f"TENANT#{tenant}", f"EMP#{employee}")

    def location(self, tenant: str, location: str) -> dict | None:
        return self.get(f"TENANT#{tenant}", f"LOC#{location}")

    def device(self, tenant: str, device: str) -> dict | None:
        return self.get(f"TENANT#{tenant}", f"DEVICE#{device}")

    def set_device_status(self, tenant: str, device: str, status: str) -> None:
        self.db.update_item(TableName=self.s.table, Key=enc({"pk": f"TENANT#{tenant}", "sk": f"DEVICE#{device}"}),
                            UpdateExpression="SET #s = :s", ConditionExpression="attribute_exists(pk)",
                            ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues=enc({":s": status}))

    # ---------------------------------------------------------------- write path
    def push(self, ident: Identity, raw_ops: list[Any], trace_id: str | None = None) -> list[dict]:
        """Apply ops in FIFO order. Stops at the first retryable failure so a later op never
        overtakes an earlier one; permanent rejections do not block later independent punches.
        A transient store failure (throttling, outage) becomes RETRY for that op: ops already
        committed in this batch keep their acknowledgments."""
        results: list[dict] = []
        stopped = False
        for raw in raw_ops:
            op_id = raw.get("op_id") if isinstance(raw, dict) else None
            if stopped:
                results.append({"op_id": op_id, "status": "NOT_ATTEMPTED"})
                continue
            try:
                result = self.push_one(ident, raw, trace_id)
            except Unauthorized:
                raise
            except Exception as exc:  # noqa: BLE001 - classified below, re-raised when not transient
                transient = classify(exc)
                if transient is None:
                    raise
                result = {"op_id": op_id, "status": "RETRY", "code": "BACKEND_UNAVAILABLE",
                          "retry_after_seconds": transient.retry_after_seconds}
            results.append(result)
            stopped = result["status"] == "RETRY"
        return results

    def push_one(self, ident: Identity, raw: Any, trace_id: str | None = None) -> dict:
        try:
            op = PushOp.model_validate(raw)
        except ValidationError as exc:
            op_id = raw.get("op_id") if isinstance(raw, dict) else None
            return {"op_id": op_id, "status": "REJECTED", "code": "INVALID_OP",
                    "detail": exc.errors(include_url=False, include_context=False)[:3]}
        digest = op_hash(op)
        op_pk = f"OP#{ident.tenant_id}#{op.op_id}"
        p = op.payload
        tenant, location = ident.tenant_id, ident.location_id
        op_key, emp_key = (op_pk, "OP"), (f"TENANT#{tenant}", f"EMP#{p.employee_id}")
        meta_key, state_key = (feed_pk(tenant, location), "#META"), (f"TENANT#{tenant}", f"EMPSTATE#{p.employee_id}")
        pre = self.get_many([op_key, emp_key, meta_key, state_key]) if self.batch_reads else None
        existing = pre[op_key] if pre else self.get(*op_key)
        if existing:
            return self._replay(existing, ident, digest)
        reason = (self.authorizer.authorize(ident, op, employee=pre[emp_key]) if pre
                  else self.authorizer.authorize(ident, op))
        if reason:
            return self._reject(ident, op, digest, reason)

        for attempt in range(self.contention.max_attempts):
            now = self.clock()
            if pre is None:
                fresh = self.get_many([meta_key, state_key]) if self.batch_reads else \
                    {meta_key: self.get(*meta_key), state_key: self.get(*state_key)}
            else:
                fresh, pre = pre, None  # first attempt reuses the prefetched items
            meta = fresh[meta_key]
            rev = (meta["rev"] if meta else 0) + 1
            raw_state = fresh[state_key]
            state = _state(raw_state)
            decision = decide(p, state, now, self.s.max_skew_seconds, self.s.late_sync_seconds)
            result = {"op_id": str(op.op_id), "status": "APPLIED", "rev": rev, "punch_id": str(p.punch_id),
                      "flags": list(decision.flags), "effective_time": iso(decision.effective_time),
                      "server_time": iso(now)}
            journal = {"pk": feed_pk(tenant, location), "sk": rev_key(rev), "kind": "punch", "schema_version": 1,
                       "tenant_id": tenant, "org_id": ident.org_id, "location_id": location, "rev": rev,
                       "punch_id": str(p.punch_id), "op_id": str(op.op_id), "employee_id": p.employee_id,
                       "device_id": ident.device_id, "device_seq": op.seq, "punch_type": p.punch_type,
                       "device_time": p.device_time.isoformat(), "clock_offset_ms": p.clock_offset_ms,
                       "effective_time": result["effective_time"], "server_time": result["server_time"],
                       "flags": list(decision.flags)}
            ns = decision.next_state
            items = [
                _put({"pk": op_pk, "sk": "OP", "kind": "op", "tenant_id": tenant, "device_id": ident.device_id,
                      "digest": digest, "result": result, "created_at": iso(now), "trace_id": trace_id},
                     "attribute_not_exists(pk)", table=self.s.table),
                _put({"pk": f"PUNCH#{tenant}#{p.punch_id}", "sk": "PUNCH", "kind": "punch_guard",
                      "op_id": str(op.op_id), "rev": rev, "location_id": location},
                     "attribute_not_exists(pk)", table=self.s.table),
                _put({"pk": feed_pk(tenant, location), "sk": "#META", "kind": "feed_meta", "rev": rev},
                     "#r = :old" if meta else "attribute_not_exists(pk)", table=self.s.table,
                     names={"#r": "rev"} if meta else None, values={":old": rev - 1} if meta else None),
                _put(journal, "attribute_not_exists(pk)", table=self.s.table),
                _put({"pk": f"TENANT#{tenant}", "sk": f"EMPSTATE#{p.employee_id}", "kind": "employee_state",
                      "status": ns.status, "last_in": iso(ns.last_in) if ns.last_in else None,
                      "last_effective": iso(ns.last_effective) if ns.last_effective else None,
                      "version": ns.version},
                     "#v = :v" if raw_state else "attribute_not_exists(pk)", table=self.s.table,
                     names={"#v": "version"} if raw_state else None,
                     values={":v": state.version} if raw_state else None),
                {"Update": {"TableName": self.s.table,
                            "Key": enc({"pk": f"TENANT#{tenant}", "sk": f"DEVICE#{ident.device_id}"}),
                            "UpdateExpression": "SET last_seq = :seq",
                            "ConditionExpression": "#st = :active AND last_seq < :seq",
                            "ExpressionAttributeNames": {"#st": "status"},
                            "ExpressionAttributeValues": enc({":seq": op.seq, ":active": "active"})}},
            ]
            try:
                if self.before_transact:
                    self.before_transact(items)
                self.db.transact_write_items(TransactItems=items)
                return result
            except ClientError as exc:
                code = exc.response["Error"]["Code"]
                if code not in ("TransactionCanceledException", "TransactionConflictException"):
                    raise
                codes = cancellation_codes(exc) if code == "TransactionCanceledException" else []
                failed = {i for i, c in enumerate(codes) if c not in ("None", "")}
                if 0 in failed:  # someone (a retry of this op) won the race
                    return self._replay(self.get(op_pk, "OP"), ident, digest)
                if 1 in failed:
                    return self._reject(ident, op, digest, "PUNCH_ID_REUSED")
                if 5 in failed:
                    dev = self.device(tenant, ident.device_id)
                    if not dev or dev.get("status") != "active":
                        raise Unauthorized("device_revoked") from exc
                    if int(dev.get("last_seq", 0)) >= op.seq:
                        return self._reject(ident, op, digest, "SEQ_REGRESSION")
                # 2/4 or TransactionConflict: another writer moved the counter or employee state.
                if self.observer:
                    self.observer.contention_retry()
                time.sleep(self.contention.delay(attempt))
        return {"op_id": str(op.op_id), "status": "RETRY", "code": "CONTENTION"}

    def _reject(self, ident: Identity, op: PushOp, digest: str, code: str) -> dict:
        """Persist a deterministic rejection so a retry returns the same answer."""
        result = {"op_id": str(op.op_id), "status": "REJECTED", "code": code}
        try:
            self.put({"pk": f"OP#{ident.tenant_id}#{op.op_id}", "sk": "OP", "kind": "op",
                      "tenant_id": ident.tenant_id, "device_id": ident.device_id, "digest": digest,
                      "result": result, "created_at": iso(self.clock())}, "attribute_not_exists(pk)")
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            return self._replay(self.get(f"OP#{ident.tenant_id}#{op.op_id}", "OP"), ident, digest)
        return result

    @staticmethod
    def _replay(existing: dict, ident: Identity, digest: str) -> dict:
        if existing.get("device_id") != ident.device_id or existing.get("digest") != digest:
            return {"op_id": existing["result"]["op_id"], "status": "REJECTED", "code": "IDEMPOTENCY_KEY_REUSED"}
        stored = dict(existing["result"])
        if stored["status"] == "APPLIED":
            stored["status"] = "DUPLICATE"
        return stored

    # ---------------------------------------------------------------- read path
    def pull(self, ident: Identity, cursor: int, limit: int = 200) -> dict:
        try:
            resp = self._query_feed(ident, cursor, limit)
        except Exception as exc:  # noqa: BLE001
            transient = classify(exc)
            if transient is None:
                raise
            raise transient from exc
        items = [dec(i) for i in resp.get("Items", [])]
        next_cursor = items[-1]["rev"] if items else cursor
        if ident.device_kind == "personal":
            items = [i for i in items if i["employee_id"] == ident.employee_id]
        return {"changes": [public_punch(i) for i in items], "cursor": next_cursor,
                "has_more": "LastEvaluatedKey" in resp, "server_time": iso(self.clock())}

    def _query_feed(self, ident: Identity, cursor: int, limit: int) -> dict:
        return self.db.query(
            TableName=self.s.table, ConsistentRead=True, Limit=limit,
            KeyConditionExpression="pk = :pk AND sk > :from",
            ExpressionAttributeValues=enc({":pk": feed_pk(ident.tenant_id, ident.location_id),
                                           ":from": rev_key(cursor)}))

    # ---------------------------------------------------------------- diagnostics (admin only)
    def op_record(self, tenant: str, op_id: str) -> dict | None:
        return self.get(f"OP#{tenant}#{op_id}", "OP")

    def journal_gaps(self, tenant: str, location: str) -> dict:
        """Verify the journal holds exactly revisions 1..head with no gap (reads keys only)."""
        head = self.head_rev(tenant, location)
        revs: list[int] = []
        args: dict[str, Any] = {"TableName": self.s.table, "ConsistentRead": True,
                                "KeyConditionExpression": "pk = :pk AND begins_with(sk, :p)",
                                "ProjectionExpression": "sk",
                                "ExpressionAttributeValues": enc({":pk": feed_pk(tenant, location), ":p": "REV#"})}
        while True:
            resp = self.db.query(**args)
            revs += [int(dec(i)["sk"][4:]) for i in resp.get("Items", [])]
            if "LastEvaluatedKey" not in resp:
                break
            args["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
        present = set(revs)
        missing = [r for r in range(1, head + 1) if r not in present]
        beyond = sorted(r for r in present if r > head)
        return {"tenant_id": tenant, "location_id": location, "head_rev": head, "journal_items": len(revs),
                "missing_revs": missing[:100], "revs_beyond_head": beyond[:100],
                "ok": not missing and not beyond}

    def journal_punch_ids(self, tenant: str, location: str) -> dict[int, str]:
        """rev -> punch_id for a whole feed (reconciliation; production compares daily checksums)."""
        out: dict[int, str] = {}
        args: dict[str, Any] = {"TableName": self.s.table, "ConsistentRead": True,
                                "KeyConditionExpression": "pk = :pk AND begins_with(sk, :p)",
                                "ProjectionExpression": "rev, punch_id",
                                "ExpressionAttributeValues": enc({":pk": feed_pk(tenant, location), ":p": "REV#"})}
        while True:
            resp = self.db.query(**args)
            out.update((i["rev"], i["punch_id"]) for i in map(dec, resp.get("Items", [])))
            if "LastEvaluatedKey" not in resp:
                return out
            args["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    def head_rev(self, tenant: str, location: str) -> int:
        meta = self.get(feed_pk(tenant, location), "#META")
        return meta["rev"] if meta else 0

    def journal_item(self, tenant: str, location: str, rev: int) -> dict | None:
        return self.get(feed_pk(tenant, location), rev_key(rev))

    def scan_journal(self, page_size: int = 500):
        """Full-table scan for backfill/reconciliation (production: DynamoDB export to S3)."""
        args: dict[str, Any] = {"TableName": self.s.table, "Limit": page_size, "ConsistentRead": True,
                                "FilterExpression": "kind = :k", "ExpressionAttributeValues": enc({":k": "punch"})}
        while True:
            resp = self.db.scan(**args)
            for item in resp.get("Items", []):
                yield dec(item)
            if "LastEvaluatedKey" not in resp:
                return
            args["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    def feeds(self) -> list[tuple[str, str, int]]:
        args: dict[str, Any] = {"TableName": self.s.table, "FilterExpression": "kind = :k",
                                "ExpressionAttributeValues": enc({":k": "feed_meta"}), "ConsistentRead": True}
        out = []
        while True:
            resp = self.db.scan(**args)
            for item in map(dec, resp.get("Items", [])):
                _, tenant, location = item["pk"].split("#", 2)
                out.append((tenant, location, item["rev"]))
            if "LastEvaluatedKey" not in resp:
                return out
            args["ExclusiveStartKey"] = resp["LastEvaluatedKey"]


PUBLIC_FIELDS = ("rev", "punch_id", "op_id", "employee_id", "device_id", "punch_type", "device_time",
                 "effective_time", "server_time", "flags", "location_id")


def public_punch(item: dict) -> dict:
    return {k: item.get(k) for k in PUBLIC_FIELDS}


def _state(raw: dict | None) -> EmployeeState:
    if not raw:
        return EmployeeState()
    parse = lambda v: datetime.fromisoformat(v.replace("Z", "+00:00")) if v else None
    return EmployeeState(raw["status"], parse(raw.get("last_in")), parse(raw.get("last_effective")), raw["version"])


def _put(item: dict, condition: str, *, table: str, names: dict | None = None, values: dict | None = None) -> dict:
    op: dict[str, Any] = {"TableName": table, "Item": enc(item), "ConditionExpression": condition}
    if names:
        op["ExpressionAttributeNames"] = names
    if values:
        op["ExpressionAttributeValues"] = enc(values)
    return {"Put": op}
