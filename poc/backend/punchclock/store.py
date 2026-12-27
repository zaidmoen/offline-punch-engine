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
employee state and device sequence together, with employee/session authorization checks,
so a business effect is either fully present or absent. The journal is append-only:
no code path updates or deletes a REV# item.
"""
from __future__ import annotations

import random
import re
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.config import Config
from botocore.exceptions import (ClientError, ConnectionClosedError, ConnectTimeoutError,
                                 EndpointConnectionError, ReadTimeoutError)
from pydantic import ValidationError

from .config import Settings
from .domain import (EmployeeState, Identity, PushOp, decide, iso, op_hash)

_ser, _de = TypeSerializer(), TypeDeserializer()
REV_WIDTH = 12
MAX_WRITE_ATTEMPTS = 8
# A cancellation is not evidence of a failed business condition. Only durable
# authoritative state can justify a permanent rejection.
RETRYABLE_DYNAMO_ERRORS = frozenset({
    "TransactionConflictException", "TransactionInProgressException",
    "ProvisionedThroughputExceededException", "ThrottlingException",
    "RequestLimitExceeded", "InternalServerError", "ServiceUnavailable",
})
TRANSIENT_CANCELLATIONS = frozenset({
    "None", "", "TransactionConflict", "ProvisionedThroughputExceeded", "ThrottlingError",
})
AMBIGUOUS_TRANSPORT_ERRORS = (ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError, ReadTimeoutError)
WRITE_FAILURES = (ClientError,) + AMBIGUOUS_TRANSPORT_ERRORS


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
        return [r.get("Code") or "None" for r in reasons]
    match = re.search(r"\[(.*)\]", exc.response.get("Error", {}).get("Message", ""))
    return [c.strip() for c in match.group(1).split(",")] if match else []


class Store:
    def __init__(self, settings: Settings, client=None, clock: Callable[[], datetime] | None = None):
        self.s = settings
        self.db = client or boto3.client(
            "dynamodb", endpoint_url=settings.dynamodb_endpoint,
            config=Config(retries={"max_attempts": 3, "mode": "standard"}, connect_timeout=3, read_timeout=10))
        self.clock = clock or (lambda: datetime.now(timezone.utc))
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

    def location(self, tenant: str, location: str) -> dict | None:
        return self.get(f"TENANT#{tenant}", f"LOC#{location}")

    def device(self, tenant: str, device: str) -> dict | None:
        return self.get(f"TENANT#{tenant}", f"DEVICE#{device}")

    def set_device_status(self, tenant: str, device: str, status: str) -> None:
        self.db.update_item(TableName=self.s.table, Key=enc({"pk": f"TENANT#{tenant}", "sk": f"DEVICE#{device}"}),
                            UpdateExpression="SET #s = :s", ConditionExpression="attribute_exists(pk)",
                            ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues=enc({":s": status}))

    # ---------------------------------------------------------------- write path
    def push(self, ident: Identity, raw_ops: list[Any]) -> list[dict]:
        """Apply ops in FIFO order. Stops at the first retryable failure so a later op never
        overtakes an earlier one; permanent rejections do not block later independent punches."""
        results: list[dict] = []
        stopped = False
        for raw in raw_ops:
            op_id = raw.get("op_id") if isinstance(raw, dict) else None
            if stopped:
                results.append({"op_id": op_id, "status": "NOT_ATTEMPTED"})
                continue
            result = self.push_one(ident, raw)
            results.append(result)
            stopped = result["status"] == "RETRY"
        return results

    def push_one(self, ident: Identity, raw: Any) -> dict:
        try:
            op = PushOp.model_validate(raw)
        except ValidationError as exc:
            op_id = raw.get("op_id") if isinstance(raw, dict) else None
            return {"op_id": op_id, "status": "REJECTED", "code": "INVALID_OP",
                    "detail": exc.errors(include_url=False, include_context=False)[:3]}
        digest = op_hash(op)
        op_pk = f"OP#{ident.tenant_id}#{op.op_id}"
        existing = self.get(op_pk, "OP")
        if existing:
            return self._replay(existing, ident, digest)
        reason = self._authorize(ident, op)
        if reason:
            return self._reject(ident, op, digest, reason)

        p = op.payload
        tenant, location = ident.tenant_id, ident.location_id
        for attempt in range(MAX_WRITE_ATTEMPTS):
            now = self.clock()
            meta = self.get(feed_pk(tenant, location), "#META")
            rev = (meta["rev"] if meta else 0) + 1
            raw_state = self.get(f"TENANT#{tenant}", f"EMPSTATE#{p.employee_id}")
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
                      "digest": digest, "result": result, "created_at": iso(now)},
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
                            "ConditionExpression": (
                                "#st = :active AND last_seq < :seq AND location_id = :location "
                                "AND org_id = :org AND device_kind = :kind"
                                + (" AND employee_id = :employee" if ident.device_kind == "personal" else "")
                            ),
                            "ExpressionAttributeNames": {"#st": "status"},
                            "ExpressionAttributeValues": enc({
                                ":seq": op.seq, ":active": "active", ":location": location,
                                ":org": ident.org_id, ":kind": ident.device_kind,
                                **({":employee": ident.employee_id} if ident.device_kind == "personal" else {}),
                            })}},
                # Authorization must still hold when the punch commits, not just when
                # the request first passes the API's authorization checks.
                {"ConditionCheck": {"TableName": self.s.table,
                                    "Key": enc({"pk": f"TENANT#{tenant}", "sk": f"EMP#{p.employee_id}"}),
                                    "ConditionExpression": "#st = :active AND contains(#locs, :location)",
                                    "ExpressionAttributeNames": {"#st": "status", "#locs": "locations"},
                                    "ExpressionAttributeValues": enc({":active": "active", ":location": location})}},
                {"ConditionCheck": {"TableName": self.s.table,
                                    "Key": enc({"pk": f"SESSION#{ident.session_id}", "sk": "SESSION"}),
                                    "ConditionExpression": "revoked = :no AND tenant_id = :tenant AND device_id = :device",
                                    "ExpressionAttributeValues": enc({
                                        ":no": False, ":tenant": tenant, ":device": ident.device_id,
                                    })}},
            ]
            try:
                if self.before_transact:
                    self.before_transact(items)
                self.db.transact_write_items(TransactItems=items)
                return result
            except WRITE_FAILURES as exc:
                # A timeout can occur AFTER DynamoDB commits. An indexed cancellation
                # reason can also be transient, even on the idempotency/punch guard.
                # Never infer a duplicate or permanent rejection from its index alone.
                check_conditions = False
                if isinstance(exc, ClientError):
                    code = exc.response["Error"]["Code"]
                    if code == "TransactionCanceledException":
                        codes = cancellation_codes(exc)
                        if any(c not in TRANSIENT_CANCELLATIONS and c != "ConditionalCheckFailed" for c in codes):
                            raise  # malformed transaction / non-retryable infrastructure fault
                        check_conditions = not codes or "ConditionalCheckFailed" in codes
                    elif code not in RETRYABLE_DYNAMO_ERRORS:
                        raise
                try:
                    existing = self.get(op_pk, "OP")
                    if existing:
                        return self._replay(existing, ident, digest)
                    if check_conditions:
                        recovered = self._resolve_conditions(ident, op, digest)
                        if recovered is not None:
                            return recovered
                except ClientError as recovery_error:
                    if recovery_error.response["Error"]["Code"] not in RETRYABLE_DYNAMO_ERRORS:
                        raise
                    # Recovery read is unavailable; the outcome is still uncertain.
                except AMBIGUOUS_TRANSPORT_ERRORS:
                    pass
                if attempt + 1 < MAX_WRITE_ATTEMPTS:
                    time.sleep(random.uniform(0, min(1.0, 0.01 * 2 ** attempt)))
        # Never persist RETRY in the idempotency ledger. The client retains its
        # FIFO head and can safely resend the exact same operation.
        return {"op_id": str(op.op_id), "status": "RETRY", "code": "CONTENTION"}

    def _resolve_conditions(self, ident: Identity, op: PushOp, digest: str) -> dict | None:
        """Resolve a conditional cancellation using strongly consistent reads.

        If another writer merely changed a counter or state version, retry with
        a fresh snapshot. Durable business conflicts are confirmed before they
        become permanent outbox rejections.
        """
        tenant = ident.tenant_id
        dev = self.device(tenant, ident.device_id)
        if (not dev or dev.get("status") != "active" or dev.get("location_id") != ident.location_id
                or dev.get("org_id") != ident.org_id or dev.get("device_kind") != ident.device_kind
                or (ident.device_kind == "personal" and dev.get("employee_id") != ident.employee_id)):
            raise Unauthorized("device_revoked")
        session = self.get(f"SESSION#{ident.session_id}", "SESSION")
        if (not session or session.get("revoked") is not False
                or session.get("tenant_id") != tenant or session.get("device_id") != ident.device_id):
            raise Unauthorized("session_revoked")
        guard = self.get(f"PUNCH#{tenant}#{op.payload.punch_id}", "PUNCH")
        if guard:
            if guard.get("op_id") == str(op.op_id):
                # It may have committed between the two recovery reads.
                existing = self.get(f"OP#{tenant}#{op.op_id}", "OP")
                return self._replay(existing, ident, digest) if existing else None
            return self._reject(ident, op, digest, "PUNCH_ID_REUSED")
        if int(dev.get("last_seq", 0)) >= op.seq:
            return self._reject(ident, op, digest, "SEQ_REGRESSION")
        reason = self._authorize(ident, op)
        return self._reject(ident, op, digest, reason) if reason else None

    def _authorize(self, ident: Identity, op: PushOp) -> str | None:
        emp = self.get(f"TENANT#{ident.tenant_id}", f"EMP#{op.payload.employee_id}")
        if not emp or emp.get("status") != "active":
            return "EMPLOYEE_NOT_FOUND"  # identical code for other-tenant and unknown employees
        if ident.location_id not in (emp.get("locations") or []):
            return "EMPLOYEE_NOT_AT_LOCATION"
        if ident.device_kind == "personal" and op.payload.employee_id != ident.employee_id:
            return "EMPLOYEE_MISMATCH"
        return None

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
            existing = self.get(f"OP#{ident.tenant_id}#{op.op_id}", "OP")
            if existing is None:
                return {"op_id": str(op.op_id), "status": "RETRY", "code": "CONTENTION"}
            return self._replay(existing, ident, digest)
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
        resp = self.db.query(
            TableName=self.s.table, ConsistentRead=True, Limit=limit,
            KeyConditionExpression="pk = :pk AND sk > :from",
            ExpressionAttributeValues=enc({":pk": feed_pk(ident.tenant_id, ident.location_id),
                                           ":from": rev_key(cursor)}))
        items = [dec(i) for i in resp.get("Items", [])]
        next_cursor = items[-1]["rev"] if items else cursor
        if ident.device_kind == "personal":
            items = [i for i in items if i["employee_id"] == ident.employee_id]
        return {"changes": [public_punch(i) for i in items], "cursor": next_cursor,
                "has_more": "LastEvaluatedKey" in resp, "server_time": iso(self.clock())}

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
