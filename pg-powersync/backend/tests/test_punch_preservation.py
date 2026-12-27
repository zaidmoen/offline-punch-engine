"""Phase 1 regression tests: C1 durable punch preservation and C2 capture-time scope integrity.

STATUS: NOT RUN. Written against real PostgreSQL (same fixtures as test_clocks.py); not yet executed.

Each test states the invariant it protects. Numbers refer to the Phase 1 regression list.
"""
import threading
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from clockapi.clocks import LostResponse
from conftest import capture, device, move_device, needs_pg, punch, rows, set_employee_status

pytestmark = needs_pg

ATTENDANCE_TABLES = ("punches", "actual_clocks", "clock_conflicts", "outbox")


def counts(db) -> dict:
    return {t: len(rows(db, f"SELECT 1 FROM {t}")) for t in ATTENDANCE_TABLES}


def review(db, op: dict) -> list[dict]:
    return rows(db, "SELECT * FROM punch_review_queue WHERE op_id=%s", op["op_id"])


# ------------------------------------------------------------------------------------------- inactive employee (C1)
def test_01_employee_deactivated_after_offline_clock_out_is_preserved_without_attendance_effect(clocks, db):
    """Invariant: a CLOCK_OUT recorded offline for an employee deactivated before upload is durably stored with its
    raw device time and receipt time, classified NEEDS_REVIEW/EMPLOYEE_INACTIVE, and the OPEN clock is untouched."""
    me = device(db)
    t_in = datetime.now(timezone.utc) - timedelta(hours=8)
    assert clocks.apply_batch(me, [punch(1, at=t_in, capture=capture(me))])[0]["status"] == "ACCEPTED"
    (clock_before,) = rows(db, "SELECT * FROM actual_clocks")
    before = counts(db)
    t_out = datetime.now(timezone.utc) - timedelta(minutes=30)          # recorded while offline
    set_employee_status(db, "e100", "inactive")                         # deactivated before the upload
    out = punch(2, kind="CLOCK_OUT", at=t_out, capture=capture(me))
    res = clocks.apply_batch(me, [out])[0]
    assert res["status"] == "QUARANTINED" and res["code"] == "EMPLOYEE_INACTIVE" and res["stored_for_review"] is True
    (rec,) = review(db, out)
    assert rec["reason"] == "EMPLOYEE_INACTIVE" and rec["review_status"] == "NEEDS_REVIEW"
    assert rec["device_time"] == t_out and rec["received_at"] is not None and rec["punch_type"] == "CLOCK_OUT"
    assert rec["payload"]["payload"]["employee_id"] == "e100"
    assert counts(db) == before                                         # 17 + 18: no attendance row, no outbox event
    (clock_after,) = rows(db, "SELECT * FROM actual_clocks")
    assert clock_after == clock_before                                  # not opened, closed or versioned


def test_02_employee_deactivated_before_capture_is_classified_the_same(clocks, db):
    """Invariant: the classification depends on server state, never on the (untrusted) device time."""
    me = device(db)
    set_employee_status(db, "e100", "inactive")
    op = punch(1, at=datetime.now(timezone.utc), capture=capture(me))   # captured after deactivation
    res = clocks.apply_batch(me, [op])[0]
    assert (res["status"], res["code"]) == ("QUARANTINED", "EMPLOYEE_INACTIVE")
    assert len(review(db, op)) == 1 and rows(db, "SELECT 1 FROM actual_clocks") == []


def test_03_unknown_employee_is_preserved(clocks, db):
    """Invariant: an unknown employee reference is preserved (C1), not dropped, and changes nothing."""
    me = device(db)
    op = punch(1, "nobody", capture=capture(me))
    res = clocks.apply_batch(me, [op])[0]
    assert (res["status"], res["code"]) == ("QUARANTINED", "EMPLOYEE_NOT_FOUND")
    assert review(db, op)[0]["employee_ref"] == "nobody"
    assert counts(db) == {t: 0 for t in ATTENDANCE_TABLES}


def test_04_other_tenants_employee_is_indistinguishable_from_unknown(clocks, db):
    """Invariant: no cross-tenant existence oracle. tenant-b's e200 and a non-existent id produce the same response
    shape and code for a tenant-a device, and the record is stored under tenant-a only."""
    me = device(db)
    foreign, unknown = punch(1, "e200", capture=capture(me)), punch(2, "zz999", capture=capture(me))
    r1, r2 = clocks.apply_batch(me, [foreign, unknown])
    assert r1["code"] == r2["code"] == "EMPLOYEE_NOT_FOUND" and set(r1) == set(r2)
    assert {r["tenant_id"] for r in rows(db, "SELECT tenant_id FROM punch_review_queue")} == {"tenant-a"}
    assert rows(db, "SELECT 1 FROM punch_review_queue WHERE tenant_id='tenant-b'") == []


# ------------------------------------------------------------------------------------------- idempotency of quarantine
def test_05_duplicate_upload_of_quarantined_punch_replays_same_record(clocks, db):
    """Invariant: retries never create a second review record; the replay carries the same review_id."""
    me = device(db)
    op = punch(1, "nobody", capture=capture(me))
    first = clocks.apply_batch(me, [op])[0]
    again = clocks.apply_batch(me, [op])[0]
    assert again["status"] == "QUARANTINED" and again["replayed"] is True and again["review_id"] == first["review_id"]
    assert len(review(db, op)) == 1


def test_06_lost_response_after_quarantine_commit(clocks, db):
    """Invariant: the review record and the idempotency result commit together; the retry after a lost response
    returns the stored acknowledgement and writes nothing new."""
    me = device(db)
    op = punch(1, "nobody", capture=capture(me))
    with pytest.raises(LostResponse):
        clocks.apply_batch(me, [op], fault="after-commit")
    (rec,) = review(db, op)
    retry = clocks.apply_batch(me, [op])[0]
    assert retry["review_id"] == rec["id"] and retry["replayed"] is True and len(review(db, op)) == 1


def test_14_rollback_during_quarantine_leaves_nothing_then_retry_succeeds(clocks, db, monkeypatch):
    """Invariant: atomicity with the ledger. A failure after the review insert rolls back the record AND the
    processed_ops claim, so the retry is processed afresh (no orphan record, no stuck idempotency key)."""
    me = device(db)
    op = punch(1, "nobody", capture=capture(me))
    real = clocks._quarantine

    def crash(*a, **k):
        real(*a, **k)
        raise RuntimeError("crash after the review insert, before commit")

    monkeypatch.setattr(clocks, "_quarantine", crash)
    with pytest.raises(RuntimeError):
        clocks.apply_batch(me, [op])
    assert review(db, op) == [] and rows(db, "SELECT 1 FROM processed_ops WHERE op_id=%s", op["op_id"]) == []
    monkeypatch.setattr(clocks, "_quarantine", real)
    assert clocks.apply_batch(me, [op])[0]["status"] == "QUARANTINED" and len(review(db, op)) == 1


def test_15_concurrent_submission_of_same_quarantined_op(clocks, db):
    """Invariant: concurrent first deliveries of one op produce exactly one review record and one fresh result."""
    me = device(db)
    op = punch(1, "nobody", capture=capture(me))
    out, barrier = [], threading.Barrier(8)

    def go():
        barrier.wait()
        out.append(clocks.apply_batch(me, [op])[0])

    threads = [threading.Thread(target=go) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert {r["status"] for r in out} == {"QUARANTINED"} and len({r["review_id"] for r in out}) == 1
    assert sum(1 for r in out if not r.get("replayed")) == 1 and len(review(db, op)) == 1


def test_16_op_id_reuse_with_different_payload_does_not_touch_the_record(clocks, db):
    """Invariant: an op_id reused with another payload is refused and the original review record is unchanged."""
    me = device(db)
    op = punch(1, "nobody", capture=capture(me))
    clocks.apply_batch(me, [op])
    (before,) = review(db, op)
    tampered = {**op, "payload": {**op["payload"], "punch_type": "CLOCK_OUT"}}
    assert clocks.apply_batch(me, [tampered])[0]["code"] == "IDEMPOTENCY_KEY_REUSED"
    assert review(db, op) == [before]


# ------------------------------------------------------------------------------------------- capture scope (C2)
def test_07_device_moved_between_locations_punch_is_preserved_not_rebooked(clocks, db):
    """Invariant: a punch captured at loc-a1 is never applied at loc-a2 after the device moved."""
    me = device(db, location="loc-a1")
    op = punch(1, "e100", capture=capture(me))                      # recorded at loc-a1, queued
    moved = move_device(db, me, "loc-a2")                           # token refresh would now carry loc-a2
    res = clocks.apply_batch(moved, [op])[0]
    assert (res["status"], res["code"]) == ("QUARANTINED", "SCOPE_MISMATCH")
    (rec,) = review(db, op)
    assert (rec["upload_location_id"], rec["capture_location_id"]) == ("loc-a2", "loc-a1")
    assert counts(db) == {t: 0 for t in ATTENDANCE_TABLES}


def test_08_employee_assigned_to_both_locations_is_not_rebooked(clocks, db):
    """Invariant: even when the employee exists at the new location (e101 is at loc-a1 AND loc-a2), the old-location
    punch is not applied there. The employee is not even looked up."""
    me = device(db, location="loc-a1")
    op = punch(1, "e101", capture=capture(me))
    moved = move_device(db, me, "loc-a2")
    assert clocks.apply_batch(moved, [op])[0]["code"] == "SCOPE_MISMATCH"
    assert rows(db, "SELECT 1 FROM actual_clocks WHERE employee_id='e101'") == []
    same_scope = punch(2, "e101", capture=capture(moved))           # recorded after the move: applied normally
    assert clocks.apply_batch(moved, [same_scope])[0]["status"] == "ACCEPTED"
    assert [r["location_id"] for r in rows(db, "SELECT location_id FROM punches")] == ["loc-a2"]


def test_09_two_tenants_sharing_a_location_id(clocks, db):
    """Invariant: tenant is part of scope. A punch captured under tenant-a/'1' uploaded by a tenant-b/'1' device is
    rejected without storing anything under either tenant; tenant-b's own punch applies to tenant-b only."""
    with db.connection() as conn:
        for tenant in ("tenant-a", "tenant-b"):
            conn.execute("INSERT INTO locations(id, tenant_id, name) VALUES ('1', %s, 'shared id')", (tenant,))
            conn.execute("INSERT INTO employees(id, tenant_id, location_id, employee_id, display_name) "
                         "VALUES (%s, %s, '1', 'same', 'Same')", (f"{tenant}:1:same", tenant))
    a, b = device(db, "tenant-a", "1"), device(db, "tenant-b", "1")
    foreign = punch(1, "same", capture=capture(a))                  # tenant-a capture...
    res = clocks.apply_batch(b, [foreign])[0]                       # ...uploaded with a tenant-b identity
    assert (res["status"], res["code"], res["stored_for_review"]) == ("REJECTED", "CAPTURE_SCOPE_FOREIGN", False)
    assert rows(db, "SELECT 1 FROM punch_review_queue") == [] and rows(db, "SELECT 1 FROM punches") == []
    own = punch(2, "same", capture=capture(b))
    assert clocks.apply_batch(b, [own])[0]["status"] == "ACCEPTED"
    assert [r["tenant_id"] for r in rows(db, "SELECT tenant_id FROM punches")] == ["tenant-b"]


def test_10_token_refresh_changing_device_scope(auth, clocks, db):
    """Invariant: after a server-side reassignment the old token is refused, a refresh yields the new scope, and
    queued ops are judged by their capture scope (stamped) or quarantined (legacy), never rebooked."""
    code = auth.create_enrollment_code("tenant-a", "loc-a1")
    device_id, tokens = auth.enroll(code, "kiosk")
    old = auth.verify(tokens.access_token)
    stamped, legacy = punch(1, "e101", capture=capture(old)), punch(2, "e101")
    with db.connection() as conn:
        conn.execute("UPDATE devices SET location_id='loc-a2' WHERE id=%s", (device_id,))
    assert rows(db, "SELECT scope_changed_at FROM devices WHERE id=%s", device_id)[0]["scope_changed_at"] is not None
    from clockapi.auth import Unauthorized
    with pytest.raises(Unauthorized) as exc:
        auth.verify(tokens.access_token)
    assert exc.value.code == "device_revoked"
    new = auth.verify(auth.refresh(tokens.refresh_token).access_token)
    assert (new.tenant_id, new.location_id, new.device_id) == ("tenant-a", "loc-a2", device_id)
    r1, r2 = clocks.apply_batch(new, [stamped, legacy])
    assert (r1["code"], r2["code"]) == ("SCOPE_MISMATCH", "CAPTURE_SCOPE_UNKNOWN")
    assert rows(db, "SELECT 1 FROM punches") == []


def test_stale_token_after_reassignment_writes_nothing_and_asks_to_retry(clocks, db):
    """Invariant: between verify() and apply, the authoritative device row wins; nothing is written under a scope
    the record no longer grants (no processed_ops claim either, so the retry is processed afresh)."""
    me = device(db, location="loc-a1")
    op = punch(1, "e100", capture=capture(me))
    move_device(db, me, "loc-a2")
    res = clocks.apply_batch(me, [op, punch(2, "e100", capture=capture(me))])   # stale identity: still loc-a1
    assert [r["status"] for r in res] == ["RETRY", "NOT_ATTEMPTED"] and res[0]["code"] == "DEVICE_SCOPE_CHANGED"
    assert rows(db, "SELECT 1 FROM processed_ops") == [] and rows(db, "SELECT 1 FROM punch_review_queue") == []


# ------------------------------------------------------------------------------------------- legacy ops (13, R5)
@pytest.fixture
def opt_in(settings, db):
    """ClockService with the explicit, time-boxed rollout opt-in LEGACY_CAPTURE_POLICY=stable_device."""
    from dataclasses import replace
    from clockapi.clocks import ClockService
    return ClockService(replace(settings, legacy_capture_policy="stable_device"), db)


def test_13a_legacy_op_is_quarantined_by_default(clocks, db):
    """Invariant (R5): with the default policy an op without capture metadata is preserved, never applied, even on a
    device with a complete and unchanged scope history."""
    me = device(db)
    op = punch(1)
    res = clocks.apply_batch(me, [op])[0]
    assert (res["status"], res["code"]) == ("QUARANTINED", "CAPTURE_SCOPE_UNKNOWN")
    assert review(db, op)[0]["capture_location_id"] is None and rows(db, "SELECT 1 FROM punches") == []


def test_13b_opt_in_applies_legacy_op_only_with_complete_unchanged_history(opt_in, db):
    """Invariant: the opt-in applies a legacy op only for a device created under scope tracking that never moved."""
    me = device(db)
    assert opt_in.apply_batch(me, [punch(1)])[0]["status"] == "ACCEPTED"


def test_13c_pre_migration_device_is_not_trusted_by_the_opt_in(opt_in, db):
    """Invariant (R5): NULL scope_changed_at on a device whose history predates tracking proves nothing."""
    me = device(db, history_complete=False)
    assert rows(db, "SELECT scope_changed_at FROM devices WHERE id=%s", me.device_id)[0]["scope_changed_at"] is None
    assert opt_in.apply_batch(me, [punch(1)])[0]["code"] == "CAPTURE_SCOPE_UNKNOWN"


def test_13d_legacy_op_after_scope_change_is_preserved_not_inferred(opt_in, db):
    """Invariant: the historical location of a legacy op is never inferred from the token issued after a move."""
    me = device(db, location="loc-a1")
    moved = move_device(db, me, "loc-a2")
    op = punch(1, "e103")                                          # e103 exists at loc-a2
    res = opt_in.apply_batch(moved, [op])[0]
    assert (res["status"], res["code"]) == ("QUARANTINED", "CAPTURE_SCOPE_UNKNOWN")
    (rec,) = review(db, op)
    assert rec["capture_location_id"] is None and rec["upload_location_id"] == "loc-a2"


def test_13e_reenrollment_with_pending_legacy_ops_is_preserved(opt_in, db):
    """Invariant: a legacy op claiming to predate the (new) device identity, i.e. queued before a re-enrollment
    without clearing, is not attributed to the new identity's scope (restrictive device-time check only)."""
    me = device(db, enrolled_days_ago=0)
    op = punch(1, at=datetime.now(timezone.utc) - timedelta(days=2))
    assert opt_in.apply_batch(me, [op])[0]["code"] == "CAPTURE_SCOPE_UNKNOWN"


def test_13f_stamped_ops_are_unaffected_by_the_legacy_policy(clocks, db):
    """Invariant: protocol-2 ops (capture present) are decided by their capture scope under either policy."""
    me = device(db, history_complete=False)
    assert clocks.apply_batch(me, [punch(1, capture=capture(me))])[0]["status"] == "ACCEPTED"


def test_13g_retry_of_op_committed_before_the_upgrade_still_replays(opt_in, db):
    """Invariant: request hashes of legacy ops are unchanged, so a lost-response retry spanning the upgrade is a
    DUPLICATE, not IDEMPOTENCY_KEY_REUSED. (The hash itself is pinned in test_domain.)"""
    me = device(db)
    op = punch(1)
    first = opt_in.apply_batch(me, [op])[0]
    assert opt_in.apply_batch(me, [op])[0] == {**first, "status": "DUPLICATE"}


def test_13h_migration_marks_preexisting_devices_history_unknown(db):
    """Invariant (migration): re-applying the schema to a database whose devices predate the column marks those
    devices history-incomplete, while devices created afterwards default to complete; re-running changes nothing."""
    from clockapi.db import apply_schema
    from conftest import TEST_DB
    old = device(db)
    with db.connection() as conn:
        conn.execute("ALTER TABLE devices DROP COLUMN scope_history_complete")   # simulate the pre-1.1 schema
    apply_schema(TEST_DB)
    new = device(db)
    apply_schema(TEST_DB)                                                        # idempotent re-run
    got = {r["id"]: r["scope_history_complete"] for r in rows(db, "SELECT id, scope_history_complete FROM devices")}
    assert got[old.device_id] is False and got[new.device_id] is True


# ------------------------------------------------------------------------------------------- isolation / existing path
def test_review_queue_is_server_only():
    """Invariant: review records are never replicated to devices: not in the publication, not granted to
    powersync_role, not in any Sync Stream. (Static check of the configuration that defines replication.)"""
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    publication = (root / "db" / "02-powersync.sql").read_text()
    streams = (root / "powersync" / "sync-config.yaml").read_text()
    assert "punch_review_queue" not in publication and "punch_review_queue" not in streams


def test_review_queue_not_readable_by_powersync_role(db):
    """Invariant: least privilege at the database level (role exists cluster-wide in the compose stack)."""
    with db.connection() as conn:
        if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname='powersync_role'").fetchone():
            pytest.skip("powersync_role not present in this cluster")
        ok = conn.execute("SELECT has_table_privilege('powersync_role', 'punch_review_queue', 'SELECT') AS ok").fetchone()["ok"]
    assert ok is False


def test_cross_tenant_capture_is_refused_by_database_constraint(db):
    """Invariant: even if code were wrong, another tenant's capture data cannot be stored under this tenant."""
    import psycopg
    me = device(db)
    with db.connection() as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("INSERT INTO punch_review_queue(id, tenant_id, device_id, upload_location_id, capture_tenant_id, op_id, "
                     "punch_id, employee_ref, punch_type, device_seq, device_time, received_at, reason, payload) VALUES "
                     "(%s,'tenant-a',%s,'loc-a1','tenant-b',%s,%s,'e1','CLOCK_IN',1,now(),now(),'SCOPE_MISMATCH','{}')",
                     (str(uuid.uuid4()), me.device_id, str(uuid.uuid4()), str(uuid.uuid4())))


def test_20_successful_upload_with_capture_behaves_as_before(clocks, db):
    """Invariant: the normal path is unchanged: same-scope ops are ACCEPTED, emit the same outbox message and
    replay as DUPLICATE; nothing is written to the review queue."""
    me = device(db)
    op = punch(1, capture=capture(me))
    first = clocks.apply_batch(me, [op])[0]
    assert first["status"] == "ACCEPTED" and first["outcome"] == "APPLIED"
    assert clocks.apply_batch(me, [op])[0]["status"] == "DUPLICATE"
    assert len(rows(db, "SELECT 1 FROM outbox WHERE message_code='ACTUAL-CLOCK-APP-SYNC-LAMBDA-001'")) == 1
    assert rows(db, "SELECT 1 FROM punch_review_queue") == []


# ------------------------------------------------------------------------------------------- client downgrade (R2)
def strip_capture(op: dict) -> dict:
    """What a protocol-1 client sends for a queued protocol-2 op after a client downgrade: same op_id, no capture."""
    return {k: v for k, v in op.items() if k != "capture"}


def test_downgraded_client_retrying_a_committed_op_cannot_create_a_second_effect(clocks, db):
    """Invariant: after a v2 op committed (response lost) and the client was downgraded, the stripped retry has a
    different request hash: IDEMPOTENCY_KEY_REUSED, and the committed effect is unchanged."""
    me = device(db)
    op = punch(1, capture=capture(me))
    with pytest.raises(LostResponse):
        clocks.apply_batch(me, [op], fault="after-commit")
    before = counts(db)
    assert clocks.apply_batch(me, [strip_capture(op)])[0]["code"] == "IDEMPOTENCY_KEY_REUSED"
    assert counts(db) == before and len(rows(db, "SELECT 1 FROM punches")) == 1


def test_downgraded_client_sending_a_never_uploaded_op_is_preserved_not_applied(clocks, db):
    """Invariant: a queued v2 op that a downgraded client sends without its capture scope is preserved for review
    (CAPTURE_SCOPE_UNKNOWN) under the default policy, never applied on an unproven scope."""
    me = device(db)
    stripped = strip_capture(punch(1, capture=capture(me)))
    res = clocks.apply_batch(me, [stripped])[0]
    assert (res["status"], res["code"]) == ("QUARANTINED", "CAPTURE_SCOPE_UNKNOWN")
    assert rows(db, "SELECT 1 FROM punches") == [] and len(review(db, stripped)) == 1
