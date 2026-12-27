"""Authoritative clock write path: every queued client mutation lands here (PowerSync uploadData -> this API).

Exactly-once business effect under at-least-once delivery, per op, in ONE PostgreSQL transaction:

  0. re-read the authoritative device row (FOR SHARE): it must still grant the token's (tenant, location).
  1. claim the idempotency key: INSERT processed_ops ... ON CONFLICT DO NOTHING
       - a concurrent request with the same op_id blocks on the row lock, then sees the committed row and replays;
       - a retry after a lost response finds the committed row and replays the stored result (DUPLICATE).
  1b. capture scope (C2): an op recorded under another location of this tenant, or a legacy op whose capture
      scope cannot be established, is preserved in punch_review_queue (QUARANTINED) and never applied; an op
      recorded under another tenant is REJECTED and nothing of it is stored here.
  2. authorize the employee against (tenant, location) taken from the verified token, never from the body.
     Unknown or inactive employee, or a reused punch_id: preserved in punch_review_queue (C1), no attendance effect.
  3. serialize all punches of one employee at one location (transaction-scoped advisory lock), then read the
     employee row FOR SHARE so its status cannot change before this op commits.
  4. apply the domain decision: punch row, actual clock insert/update, conflict row.
  5. write outbox rows (SNS messages) in the same transaction.
  6. store the result in processed_ops.

Database constraints back this up even if code is wrong: punches.id (punch_id) and processed_ops PK reject
duplicates; one_open_clock_per_employee forbids two OPEN clocks; CHECK(clock_out >= clock_in).
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import psycopg
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from .config import Settings
from .db import Database
from .domain import (CAPTURE_SCOPE_FOREIGN, EMPLOYEE_INACTIVE, EMPLOYEE_NOT_FOUND, PUNCH_ID_REUSED, Clock, Decision,
                     Identity, PunchOp, decide, effective_time, iso, op_hash, scope_decision)
from .messages import APP_SYNC_CODE, APP_SYNC_TOPIC, CONFLICT_CODE, CONFLICT_TOPIC, actual_clock_message, conflict_message

RETRYABLE = (psycopg.errors.SerializationFailure, psycopg.errors.DeadlockDetected)


class LostResponse(Exception):
    """Local fault injection: the transaction committed but the client must not see the response."""


class ClockService:
    def __init__(self, settings: Settings, db: Database, clock: Callable[[], datetime] | None = None):
        self.s, self.db = settings, db
        self.now = clock or (lambda: datetime.now(timezone.utc))
        self.window = timedelta(seconds=settings.duplicate_window_seconds)

    # ------------------------------------------------------------------ batch
    def apply_batch(self, ident: Identity, raw_ops: list[Any], fault: str | None = None) -> list[dict]:
        """Ops are applied in order. The batch stops at the first retryable failure so a later op of this device
        never overtakes an earlier one; a permanent rejection does not block later independent punches."""
        results, stopped = [], False
        for raw in raw_ops:
            if stopped:
                results.append({"op_id": raw.get("op_id") if isinstance(raw, dict) else None, "status": "NOT_ATTEMPTED"})
                continue
            r = self.apply_one(ident, raw)
            results.append(r)
            stopped = r["status"] == "RETRY"
        if fault == "after-commit":
            raise LostResponse()
        return results

    def apply_one(self, ident: Identity, raw: Any) -> dict:
        try:
            op = PunchOp.model_validate(raw)
        except ValidationError as exc:  # deterministic: a retry gets the same answer without storing anything
            return {"op_id": raw.get("op_id") if isinstance(raw, dict) else None, "status": "REJECTED",
                    "code": "INVALID_OP", "detail": exc.errors(include_url=False, include_context=False)[:3]}
        digest = op_hash(op)
        for _ in range(3):
            try:
                with self.db.connection() as conn, conn.transaction():
                    return self._apply(conn, ident, op, digest)
            except RETRYABLE:
                continue
            except psycopg.errors.UniqueViolation as exc:
                # one_open_clock_per_employee or punches PK raced past the checks: re-run, the replay path decides.
                if exc.diag.constraint_name in ("one_open_clock_per_employee", "punches_pkey", "processed_ops_pkey"):
                    continue
                raise
        return {"op_id": str(op.op_id), "status": "RETRY", "code": "CONTENTION"}

    # ------------------------------------------------------------------ one transaction
    def _apply(self, conn: psycopg.Connection, ident: Identity, op: PunchOp, digest: str) -> dict:
        op_id, p = str(op.op_id), op.payload
        # Authoritative device record, read-locked for the transaction: a concurrent reassignment (UPDATE devices)
        # waits for this op, and this op never applies under a scope the record no longer grants.
        dev = conn.execute("SELECT tenant_id, location_id, status, created_at, scope_changed_at, scope_history_complete "
                           "FROM devices WHERE id=%s FOR SHARE", (ident.device_id,)).fetchone()
        if (not dev or dev["status"] != "active" or dev["tenant_id"] != ident.tenant_id
                or dev["location_id"] != ident.location_id):
            # The token was valid at verify() but the record changed since. Write nothing; the next request gets
            # 401 and the client refreshes into the new scope, where capture metadata decides the outcome.
            return {"op_id": op_id, "status": "RETRY", "code": "DEVICE_SCOPE_CHANGED"}
        claimed = conn.execute(
            "INSERT INTO processed_ops(tenant_id, op_id, device_id, request_hash) VALUES (%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING RETURNING op_id", (ident.tenant_id, op_id, ident.device_id, digest)).fetchone()
        if not claimed:
            prev = conn.execute("SELECT device_id, request_hash, result FROM processed_ops WHERE tenant_id=%s AND op_id=%s",
                                (ident.tenant_id, op_id)).fetchone()
            return self._replay(prev, ident, digest, op_id)

        def finish(result: dict) -> dict:
            conn.execute("UPDATE processed_ops SET result=%s WHERE tenant_id=%s AND op_id=%s",
                         (Jsonb(result), ident.tenant_id, op_id))
            return result

        received = self.now()
        # C2: capture scope (client data) can only keep an op from being applied, never widen the token's scope.
        scope = scope_decision(op.capture, ident.tenant_id, ident.location_id, dev["created_at"],
                               dev["scope_changed_at"], p.device_time, self.s.legacy_capture_policy,
                               self.s.max_skew_seconds, dev["scope_history_complete"])
        if scope == CAPTURE_SCOPE_FOREIGN:  # nothing of the other tenant is stored or looked up
            return finish({"op_id": op_id, "status": "REJECTED", "code": CAPTURE_SCOPE_FOREIGN, "stored_for_review": False})
        if scope:  # SCOPE_MISMATCH / CAPTURE_SCOPE_UNKNOWN: preserved, no employee lookup, no attendance effect
            return finish(self._quarantine(conn, ident, op, scope, received))

        # Lock order (docs/postgres-powersync/transactions-and-locking.md): devices FOR SHARE -> processed_ops claim ->
        # employee advisory lock -> employees row FOR SHARE -> clock rows. The row lock makes the status we act on
        # the status at COMMIT: a concurrent deactivation (inbound upsert = row UPDATE) either commits first and is
        # seen here, or waits until this op commits. Reading the status before any lock (as before) let an op apply
        # attendance for an employee whose deactivation had already committed.
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                     (f"{ident.tenant_id}|{ident.location_id}|{p.employee_id}",))
        emp = conn.execute("SELECT * FROM employees WHERE tenant_id=%s AND location_id=%s AND employee_id=%s FOR SHARE",
                           (ident.tenant_id, ident.location_id, p.employee_id)).fetchone()
        if not emp:  # same code for another tenant's employee and an unknown one: no existence oracle
            return finish(self._quarantine(conn, ident, op, EMPLOYEE_NOT_FOUND, received))
        if emp["status"] != "active":  # provisional POC policy: preserved for review, no clock change, no event
            return finish(self._quarantine(conn, ident, op, EMPLOYEE_INACTIVE, received))
        if conn.execute("SELECT 1 FROM punches WHERE id=%s", (str(p.punch_id),)).fetchone():
            return finish(self._quarantine(conn, ident, op, PUNCH_ID_REUSED, received))

        now = received
        eff, flags = effective_time(p, now, self.s.max_skew_seconds, self.s.late_sync_seconds)
        clocks = self._clocks(conn, ident, p.employee_id, eff)
        d = decide(p.punch_type, eff, clocks, self.window)
        touched = self._apply_decision(conn, ident, emp, d, eff)
        conn.execute(
            "INSERT INTO punches(id, tenant_id, location_id, employee_id, device_id, op_id, device_seq, punch_type, "
            "device_time, effective_time, received_at, actual_clock_id, outcome, flags) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (str(p.punch_id), ident.tenant_id, ident.location_id, p.employee_id, ident.device_id, op_id, op.seq,
             p.punch_type, p.device_time, eff, now, d.clock_id, d.outcome, Jsonb(flags + d.flags)))
        conflict_id = None
        if d.conflict:
            conflict_id = self._record_conflict(conn, ident, emp, d, str(p.punch_id), now)
        for clock_id in touched:
            self._emit_clock(conn, clock_id, emp)
        return finish({"op_id": op_id, "status": "ACCEPTED", "punch_id": str(p.punch_id), "outcome": d.outcome,
                       "actual_clock_id": d.clock_id, "conflict_id": conflict_id, "effective_time": iso(eff),
                       "flags": flags + d.flags, "server_time": iso(now)})

    @staticmethod
    def _replay(prev: dict, ident: Identity, digest: str, op_id: str) -> dict:
        if prev["device_id"] != ident.device_id or prev["request_hash"] != digest:
            return {"op_id": op_id, "status": "REJECTED", "code": "IDEMPOTENCY_KEY_REUSED"}
        stored = dict(prev["result"])
        if stored["status"] == "ACCEPTED":
            stored["status"] = "DUPLICATE"  # same committed effect, reported again
        elif stored["status"] == "QUARANTINED":
            stored["replayed"] = True       # same review record (same review_id); nothing new was written
        return stored

    def _quarantine(self, conn, ident: Identity, op: PunchOp, reason: str, received: datetime) -> dict:
        """C1: durably preserve a validly formed, authenticated op that must not change attendance. Same
        transaction as the processed_ops claim, so the record and the idempotency result commit or roll back
        together. No clock, punch, conflict or outbox row is written."""
        op_id, p, c = str(op.op_id), op.payload, op.capture
        review_id = str(uuid.uuid4())
        row = conn.execute(
            "INSERT INTO punch_review_queue(id, tenant_id, device_id, upload_location_id, capture_tenant_id, "
            "capture_location_id, capture_device_id, op_id, punch_id, employee_ref, punch_type, device_seq, "
            "device_time, received_at, reason, payload) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT (tenant_id, op_id) DO NOTHING RETURNING id",
            (review_id, ident.tenant_id, ident.device_id, ident.location_id, c.tenant_id if c else None,
             c.location_id if c else None, c.device_id if c else None, op_id, str(p.punch_id), p.employee_id,
             p.punch_type, op.seq, p.device_time, received, reason, Jsonb(op.model_dump(mode="json")))).fetchone()
        if row is None:  # unreachable while processed_ops claims the op first; never create a second record
            review_id = conn.execute("SELECT id FROM punch_review_queue WHERE tenant_id=%s AND op_id=%s",
                                     (ident.tenant_id, op_id)).fetchone()["id"]
        return {"op_id": op_id, "status": "QUARANTINED", "code": reason, "stored_for_review": True,
                "review_id": review_id, "punch_id": str(p.punch_id), "review_status": "NEEDS_REVIEW",
                "received_at": iso(received), "server_time": iso(received)}

    def _clocks(self, conn, ident: Identity, employee: str, t: datetime) -> list[Clock]:
        rows = conn.execute(
            "SELECT c.*, EXISTS (SELECT 1 FROM clock_conflicts k WHERE k.actual_clock_id = c.id "
            "                    AND k.resolution = 'NEEDS_USER_ACTION') AS open_conflict "
            "FROM actual_clocks c WHERE c.tenant_id=%s AND c.location_id=%s AND c.employee_id=%s "
            "AND (c.status <> 'CLOSED' OR coalesce(c.clock_in, c.clock_out) BETWEEN %s AND %s) "
            "ORDER BY coalesce(c.clock_in, c.clock_out)",
            (ident.tenant_id, ident.location_id, employee, t - timedelta(days=2), t + timedelta(days=2))).fetchall()
        return [Clock(r["id"], r["clock_in"], r["clock_out"], r["status"], tuple(r["breaks"]), r["open_conflict"])
                for r in rows]

    def _apply_decision(self, conn, ident: Identity, emp: dict, d: Decision, t: datetime) -> list[str]:
        touched = []
        # Updates first: a DOUBLE_IN moves the old clock out of OPEN before the new OPEN clock is inserted.
        for clock_id, fields in d.updates.items():
            fields = dict(fields)
            if "clock_in" in fields:
                fields["clock_in_source"] = "TEAM_HUB"
            if "clock_out" in fields:
                fields["clock_out_source"] = "TEAM_HUB"
            if "breaks" in fields:
                fields["breaks"] = Jsonb(fields["breaks"])
            sets = ", ".join(f"{k} = %s" for k in fields)
            conn.execute(f"UPDATE actual_clocks SET {sets}, version = version + 1, updated_at = now() WHERE id = %s",
                         (*fields.values(), clock_id))
            touched.append(clock_id)
        if d.new_clock:
            nc = d.new_clock
            shift = conn.execute(  # attach the scheduled (forecast) shift this punch falls into, if any
                "SELECT shift_id, position FROM forecast_clocks WHERE tenant_id=%s AND location_id=%s AND employee_id=%s "
                "AND %s BETWEEN scheduled_start - interval '2 hours' AND scheduled_end ORDER BY scheduled_start LIMIT 1",
                (ident.tenant_id, ident.location_id, emp["employee_id"], t)).fetchone()
            conn.execute(
                "INSERT INTO actual_clocks(id, tenant_id, location_id, employee_id, shift_id, position, clock_in, "
                "clock_out, clock_in_source, clock_out_source, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (nc["id"], ident.tenant_id, ident.location_id, emp["employee_id"],
                 shift["shift_id"] if shift else None, (shift or {}).get("position") or emp["position"],
                 nc.get("clock_in"), nc.get("clock_out"), "TEAM_HUB" if nc.get("clock_in") else None,
                 "TEAM_HUB" if nc.get("clock_out") else None, nc["status"]))
            touched.append(nc["id"])
        return touched

    def _record_conflict(self, conn, ident: Identity, emp: dict, d: Decision, punch_id: str, now: datetime) -> str:
        c = d.conflict
        cid = str(uuid.uuid4())
        candidates = [v for v in (
            {"source": "TEAM_HUB", "value": iso(c["existing"])} if c["existing"] else None,
            {"source": "TEAM_HUB", "value": iso(c["incoming"]), "punch_id": punch_id} if c["incoming"] else None) if v]
        conn.execute(
            "INSERT INTO clock_conflicts(id, tenant_id, location_id, employee_id, actual_clock_id, punch_id, attribute, "
            "candidates, resolution, resolved_value, reason, created_at, resolved_at) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (cid, ident.tenant_id, ident.location_id, emp["employee_id"], c["clock_id"], punch_id, c["attribute"],
             Jsonb(candidates), c["resolution"], c["resolved"], c["reason"], now,
             now if c["resolution"] == "AUTO_RESOLVED" else None))
        self._emit_conflict(conn, cid, emp)
        return cid

    # ------------------------------------------------------------------ outbox
    def _emit_clock(self, conn, clock_id: str, emp: dict | None) -> None:
        clock = conn.execute("SELECT * FROM actual_clocks WHERE id=%s", (clock_id,)).fetchone()
        conn.execute("INSERT INTO outbox(topic, message_code, dedup_key, payload) VALUES (%s,%s,%s,%s) "
                     "ON CONFLICT (dedup_key) DO NOTHING",
                     (APP_SYNC_TOPIC, APP_SYNC_CODE, f"{APP_SYNC_CODE}:{clock_id}:{clock['version']}",
                      Jsonb(actual_clock_message(clock, emp))))

    def _emit_conflict(self, conn, conflict_id: str, emp: dict | None) -> None:
        k = conn.execute("SELECT * FROM clock_conflicts WHERE id=%s", (conflict_id,)).fetchone()
        clock = conn.execute("SELECT * FROM actual_clocks WHERE id=%s", (k["actual_clock_id"],)).fetchone()
        conn.execute("INSERT INTO outbox(topic, message_code, dedup_key, payload) VALUES (%s,%s,%s,%s) "
                     "ON CONFLICT (dedup_key) DO NOTHING",
                     (CONFLICT_TOPIC, CONFLICT_CODE, f"{CONFLICT_CODE}:{conflict_id}:{k['resolution']}",
                      Jsonb(conflict_message(k, clock, emp))))

    # ------------------------------------------------------------------ manager resolution ("needs user action")
    def resolve_conflict(self, tenant: str, conflict_id: str, value: datetime, source: str = "ADMIN") -> dict:
        """Server-side resolution of a NEEDS_USER_ACTION conflict. Devices see the result through PowerSync."""
        with self.db.connection() as conn, conn.transaction():
            k = conn.execute("SELECT * FROM clock_conflicts WHERE tenant_id=%s AND id=%s FOR UPDATE",
                             (tenant, conflict_id)).fetchone()
            if not k:
                raise LookupError("conflict not found")
            if k["resolution"] != "NEEDS_USER_ACTION":
                raise ValueError("conflict is not awaiting user action")
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                         (f"{tenant}|{k['location_id']}|{k['employee_id']}",))
            attr = k["attribute"].split(".", 1)[1]
            if attr not in ("clock_in", "clock_out"):
                raise ValueError("unsupported attribute")
            conn.execute(f"UPDATE actual_clocks SET {attr} = %s, {attr}_source = %s, version = version + 1, "
                         "updated_at = now() WHERE id = %s", (value, source, k["actual_clock_id"]))
            conn.execute("UPDATE clock_conflicts SET resolution='RESOLVED', resolved_value=%s, resolved_at=now(), "
                         "candidates = candidates || %s WHERE id=%s",
                         (value, Jsonb([{"source": source, "value": iso(value)}]), conflict_id))
            clock = conn.execute("SELECT * FROM actual_clocks WHERE id=%s", (k["actual_clock_id"],)).fetchone()
            others = conn.execute("SELECT count(*) AS n FROM clock_conflicts WHERE actual_clock_id=%s "
                                  "AND resolution='NEEDS_USER_ACTION'", (clock["id"],)).fetchone()["n"]
            if clock["clock_in"] and clock["clock_out"] and not others:
                conn.execute("UPDATE actual_clocks SET status='CLOSED', version = version + 1 WHERE id=%s", (clock["id"],))
            emp = conn.execute("SELECT * FROM employees WHERE tenant_id=%s AND location_id=%s AND employee_id=%s",
                               (tenant, k["location_id"], k["employee_id"])).fetchone()
            self._emit_clock(conn, clock["id"], emp)
            self._emit_conflict(conn, conflict_id, emp)
            return {"conflict_id": conflict_id, "actual_clock_id": clock["id"], "resolution": "RESOLVED"}
