"""Write path against real PostgreSQL: idempotency, duplicates, lost responses, concurrency, constraints, outbox."""
import threading
import uuid
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from clockapi.clocks import LostResponse
from conftest import device, needs_pg, punch, rows

pytestmark = needs_pg


@pytest.fixture
def settings(settings):
    """This suite predates capture metadata and sends protocol-1 (legacy) ops to exercise clock logic, so it runs
    with the explicit rollout opt-in LEGACY_CAPTURE_POLICY=stable_device on history-complete devices. The default
    (quarantine) and protocol-2 ops are covered in test_punch_preservation.py (R5)."""
    from dataclasses import replace
    return replace(settings, legacy_capture_policy="stable_device")


def test_accepted_then_retry_is_duplicate_with_identical_result(clocks, db):
    me = device(db)
    op = punch(1)
    first = clocks.apply_batch(me, [op])[0]
    again = clocks.apply_batch(me, [op])[0]
    assert first["status"] == "ACCEPTED" and again["status"] == "DUPLICATE"
    assert {k: v for k, v in again.items() if k != "status"} == {k: v for k, v in first.items() if k != "status"}
    assert len(rows(db, "SELECT 1 FROM punches")) == 1
    assert len(rows(db, "SELECT 1 FROM actual_clocks")) == 1


def test_lost_response_after_commit_then_retry(clocks, db):
    """PostgreSQL commits, the client never sees the response, the SDK resends the same batch."""
    me = device(db)
    batch = [punch(1), punch(2, "e101")]
    with pytest.raises(LostResponse):
        clocks.apply_batch(me, batch, fault="after-commit")
    assert len(rows(db, "SELECT 1 FROM punches")) == 2          # committed despite the "failure"
    retry = clocks.apply_batch(me, batch)
    assert [r["status"] for r in retry] == ["DUPLICATE", "DUPLICATE"]
    assert len(rows(db, "SELECT 1 FROM punches")) == 2 and len(rows(db, "SELECT 1 FROM actual_clocks")) == 2
    # Exactly one notification per clock version, despite the retry.
    assert len(rows(db, "SELECT 1 FROM outbox WHERE message_code='ACTUAL-CLOCK-APP-SYNC-LAMBDA-001'")) == 2


def test_idempotency_key_reuse_with_other_payload_is_rejected(clocks, db):
    me = device(db)
    op = punch(1)
    clocks.apply_batch(me, [op])
    tampered = {**op, "payload": {**op["payload"], "punch_type": "CLOCK_OUT"}}
    assert clocks.apply_batch(me, [tampered])[0]["code"] == "IDEMPOTENCY_KEY_REUSED"
    other_device = device(db)
    assert clocks.apply_batch(other_device, [op])[0]["code"] == "IDEMPOTENCY_KEY_REUSED"


def test_punch_id_reused_under_new_op_is_rejected(clocks, db):
    me = device(db)
    op = punch(1)
    clocks.apply_batch(me, [op])
    dup = {**op, "op_id": str(uuid.uuid4()), "seq": 2}
    res = clocks.apply_batch(me, [dup])[0]
    assert res["code"] == "PUNCH_ID_REUSED" and res["status"] == "QUARANTINED"  # Phase 1: preserved, not dropped
    assert len(rows(db, "SELECT 1 FROM punches")) == 1


def test_cross_tenant_employee_is_rejected_and_nothing_written(clocks, db):
    me = device(db, "tenant-a", "loc-a1")
    res = clocks.apply_batch(me, [punch(1, "e200"), punch(2, "e103")])  # tenant-b employee; other location
    assert [r["code"] for r in res] == ["EMPLOYEE_NOT_FOUND", "EMPLOYEE_NOT_FOUND"]
    assert rows(db, "SELECT 1 FROM punches") == [] and rows(db, "SELECT 1 FROM outbox") == []
    assert len(rows(db, "SELECT 1 FROM punch_review_queue WHERE tenant_id='tenant-a'")) == 2  # Phase 1: preserved
    assert clocks.apply_batch(me, [{"op_id": "x", "seq": 1, "payload": {}, "tenant_id": "tenant-b"}])[0]["code"] == "INVALID_OP"


def test_concurrent_identical_requests_have_one_effect(clocks, db):
    me = device(db)
    op = punch(1)
    results, barrier = [], threading.Barrier(8)

    def go():
        barrier.wait()
        results.append(clocks.apply_batch(me, [op])[0]["status"])

    threads = [threading.Thread(target=go) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert sorted(results) == ["ACCEPTED"] + ["DUPLICATE"] * 7
    assert len(rows(db, "SELECT 1 FROM punches")) == 1


def test_conflicting_punches_from_two_devices_concurrently(clocks, db):
    """Two tablets clock in the same employee within the duplicate window at the same moment."""
    a, b = device(db), device(db)
    now = datetime.now(timezone.utc)
    ops = {a: punch(1, at=now), b: punch(1, at=now + timedelta(seconds=30))}
    barrier, out = threading.Barrier(2), {}

    def go(dev):
        barrier.wait()
        out[dev.device_id] = clocks.apply_batch(dev, [ops[dev]])[0]

    threads = [threading.Thread(target=go, args=(d,)) for d in (a, b)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert {r["status"] for r in out.values()} == {"ACCEPTED"}
    (clock,) = rows(db, "SELECT * FROM actual_clocks")
    assert clock["status"] == "OPEN" and abs((clock["clock_in"] - now).total_seconds()) < 0.01  # earliest kept
    (conflict,) = rows(db, "SELECT * FROM clock_conflicts")
    assert conflict["resolution"] == "AUTO_RESOLVED" and conflict["attribute"] == "actual_clock.clock_in"
    assert {r["outcome"] for r in rows(db, "SELECT outcome FROM punches")} <= {"APPLIED", "SUPERSEDED"}
    assert rows(db, "SELECT 1 FROM outbox WHERE message_code='ACTUAL-CLOCK-CONFLICT-001'")


def test_needs_user_action_conflict_resolved_server_side(clocks, db):
    me = device(db)
    now = datetime.now(timezone.utc)
    r = clocks.apply_batch(me, [punch(1, kind="CLOCK_OUT", at=now)])[0]   # clock-out without clock-in
    assert r["outcome"] == "NEEDS_REVIEW" and r["conflict_id"]
    with pytest.raises(psycopg.errors.CheckViolation):  # DB refuses clock_in after clock_out
        clocks.resolve_conflict("tenant-a", r["conflict_id"], now + timedelta(hours=1))
    out = clocks.resolve_conflict("tenant-a", r["conflict_id"], now - timedelta(hours=8))
    (clock,) = rows(db, "SELECT * FROM actual_clocks WHERE id=%s", out["actual_clock_id"])
    assert clock["status"] == "CLOSED" and clock["clock_in_source"] == "ADMIN" and clock["version"] == 3
    with pytest.raises(LookupError):
        clocks.resolve_conflict("tenant-b", r["conflict_id"], now)  # other tenant cannot see it
    codes = [m["message_code"] for m in rows(db, "SELECT message_code FROM outbox ORDER BY id")]
    assert codes.count("ACTUAL-CLOCK-CONFLICT-001") == 2  # NEEDS_USER_ACTION then RESOLVED


def test_database_constraints_hold_without_application_code(db):
    with db.connection() as conn:
        for i in range(2):
            stmt = ("INSERT INTO actual_clocks(id, tenant_id, location_id, employee_id, clock_in, status) "
                    "VALUES (%s,'tenant-a','loc-a1','e100',now(),'OPEN')")
            if i == 0:
                conn.execute(stmt, (str(uuid.uuid4()),))
            else:
                with pytest.raises(psycopg.errors.UniqueViolation):
                    conn.execute(stmt, (str(uuid.uuid4()),))
        conn.rollback()
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute("INSERT INTO actual_clocks(id, tenant_id, location_id, employee_id, clock_in, clock_out, status) "
                         "VALUES ('x','tenant-a','loc-a1','e100',now(), now() - interval '1 hour','CLOSED')")


def test_failed_transaction_leaves_no_partial_effect(clocks, db, monkeypatch):
    me = device(db)

    def boom(*_a, **_k):
        raise RuntimeError("crash after clock + punch writes, before commit")

    monkeypatch.setattr(clocks, "_emit_clock", boom)
    with pytest.raises(RuntimeError):
        clocks.apply_batch(me, [punch(1)])
    for table in ("punches", "actual_clocks", "outbox", "processed_ops"):
        assert rows(db, f"SELECT 1 FROM {table}") == [], table


def test_batch_stops_at_retry_to_preserve_device_order(clocks, db, monkeypatch):
    me = device(db)
    real = clocks.apply_one
    calls = iter([None, "RETRY"])

    def flaky(ident, raw):
        if next(calls, None) == "RETRY":
            return {"op_id": raw["op_id"], "status": "RETRY", "code": "CONTENTION"}
        return real(ident, raw)

    monkeypatch.setattr(clocks, "apply_one", flaky)
    res = clocks.apply_batch(me, [punch(1), punch(2, "e101"), punch(3, "e102")])
    assert [r["status"] for r in res] == ["ACCEPTED", "RETRY", "NOT_ATTEMPTED"]


def test_many_offline_punches_in_one_batch(clocks, db):
    me = device(db)
    start = datetime.now(timezone.utc).replace(hour=1, minute=0, second=0, microsecond=0)  # inside today's shift
    ops, seq = [], 0
    for emp in ("e100", "e101", "e102"):
        for kind, h in (("CLOCK_IN", 0), ("BREAK_START", 2), ("BREAK_END", 2.5), ("CLOCK_OUT", 8)):
            seq += 1
            ops.append(punch(seq, emp, kind, at=start + timedelta(hours=h)))
    res = clocks.apply_batch(me, ops)
    assert {r["status"] for r in res} == {"ACCEPTED"}
    clocks_ = rows(db, "SELECT * FROM actual_clocks ORDER BY employee_id")
    assert [c["status"] for c in clocks_] == ["CLOSED"] * 3 and all(len(c["breaks"]) == 1 for c in clocks_)
    assert all(c["shift_id"] for c in clocks_)  # matched today's forecast shift
