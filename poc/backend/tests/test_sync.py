"""Write/read path against DynamoDB Local: idempotency, partial failure, tenant isolation, concurrency."""
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pytest
from botocore.exceptions import ClientError

from punchclock.store import Unauthorized
from conftest import needs_dynamo, punch_op

pytestmark = needs_dynamo


def statuses(results):
    return [r["status"] for r in results]


def test_offline_batch_is_applied_in_order_with_gap_free_revisions(store, enroll):
    _, _, ident = enroll()
    ops = [punch_op(1, "e100", "CLOCK_IN"), punch_op(2, "e101", "CLOCK_IN"), punch_op(3, "e100", "CLOCK_OUT")]
    results = store.push(ident, ops)
    assert statuses(results) == ["APPLIED"] * 3
    assert [r["rev"] for r in results] == [1, 2, 3]
    page = store.pull(ident, 0)
    assert [c["punch_id"] for c in page["changes"]] == [o["payload"]["punch_id"] for o in ops]
    assert page["cursor"] == 3 and not page["has_more"]
    assert store.pull(ident, 3)["changes"] == []


def test_lost_response_retry_is_idempotent(store, enroll):
    _, _, ident = enroll()
    op = punch_op(1)
    first = store.push(ident, [op])[0]
    # The HTTP response is lost; the client resends the identical durable op.
    again = store.push(ident, [op])[0]
    assert first["status"] == "APPLIED" and again["status"] == "DUPLICATE"
    assert again["rev"] == first["rev"] and again["punch_id"] == first["punch_id"]
    assert len(store.pull(ident, 0)["changes"]) == 1


def test_idempotency_key_reuse_with_different_payload_is_rejected(store, enroll):
    _, _, ident = enroll()
    op = punch_op(1)
    store.push(ident, [op])
    tampered = {**op, "payload": {**op["payload"], "employee_id": "e101"}}
    assert store.push(ident, [tampered])[0]["code"] == "IDEMPOTENCY_KEY_REUSED"
    _, _, other_device = enroll()
    assert store.push(other_device, [op])[0]["code"] == "IDEMPOTENCY_KEY_REUSED"
    assert len(store.pull(ident, 0)["changes"]) == 1


def test_partial_batch_failure_keeps_valid_punches(store, enroll):
    _, _, ident = enroll("tenant-a", "loc-a1")
    ops = [punch_op(1, "e100"), punch_op(2, "e200"),  # e200 belongs to tenant-b
           {"op_id": str(uuid.uuid4()), "seq": 3, "type": "PUNCH", "payload": {"bogus": True}},
           punch_op(4, "e101")]
    results = store.push(ident, ops)
    assert statuses(results) == ["APPLIED", "REJECTED", "REJECTED", "APPLIED"]
    assert results[1]["code"] == "EMPLOYEE_NOT_FOUND" and results[2]["code"] == "INVALID_OP"
    # Rejections are deterministic on retry (persisted), so the client can safely resend the batch.
    assert statuses(store.push(ident, ops)) == ["DUPLICATE", "REJECTED", "REJECTED", "DUPLICATE"]


def test_retryable_failure_stops_the_batch_to_preserve_fifo(store, enroll):
    _, _, ident = enroll()

    def always_conflict(items):
        raise ClientError({"Error": {"Code": "TransactionConflictException", "Message": "injected"}}, "TransactWriteItems")
    store.before_transact = always_conflict
    results = store.push(ident, [punch_op(1), punch_op(2)])
    assert statuses(results) == ["RETRY", "NOT_ATTEMPTED"]
    store.before_transact = None
    assert store.pull(ident, 0)["changes"] == []  # transaction failure left no partial effect
    assert statuses(store.push(ident, [punch_op(1), punch_op(2)])) == ["APPLIED", "APPLIED"]


def test_transient_transaction_failure_is_retried_server_side(store, enroll):
    _, _, ident = enroll()
    calls = {"n": 0}

    def flaky(items):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise ClientError({"Error": {"Code": "TransactionConflictException", "Message": "injected"}}, "TransactWriteItems")
    store.before_transact = flaky
    assert store.push(ident, [punch_op(1)])[0]["status"] == "APPLIED"
    assert calls["n"] == 3


def test_tenant_isolation_on_read_and_write(store, enroll):
    _, _, a = enroll("tenant-a", "loc-a1")
    _, _, a2 = enroll("tenant-a", "loc-a2")
    _, _, b = enroll("tenant-b", "loc-b1")
    store.push(a, [punch_op(1, "e100")])
    store.push(b, [punch_op(1, "e200")])
    assert {c["employee_id"] for c in store.pull(a, 0)["changes"]} == {"e100"}
    assert {c["employee_id"] for c in store.pull(b, 0)["changes"]} == {"e200"}
    assert store.pull(a2, 0)["changes"] == []  # other location in the same tenant
    # Tenant B cannot punch tenant A's employee, and the error does not reveal whether it exists.
    assert store.push(b, [punch_op(2, "e100")])[0]["code"] == "EMPLOYEE_NOT_FOUND"
    # Employee e100 is not assigned to loc-a2.
    assert store.push(a2, [punch_op(1, "e100")])[0]["code"] == "EMPLOYEE_NOT_AT_LOCATION"


def test_personal_device_can_only_punch_and_read_its_employee(store, enroll):
    _, _, me = enroll("tenant-a", "loc-a1", "personal", "e100")
    _, _, kiosk = enroll("tenant-a", "loc-a1")
    store.push(kiosk, [punch_op(1, "e101")])
    assert store.push(me, [punch_op(1, "e101")])[0]["code"] == "EMPLOYEE_MISMATCH"
    assert store.push(me, [punch_op(2, "e100")])[0]["status"] == "APPLIED"
    assert {c["employee_id"] for c in store.pull(me, 0)["changes"]} == {"e100"}


def test_sequence_regression_is_rejected_but_does_not_block(store, enroll):
    _, _, ident = enroll()
    assert store.push(ident, [punch_op(5)])[0]["status"] == "APPLIED"
    assert store.push(ident, [punch_op(3)])[0]["code"] == "SEQ_REGRESSION"
    assert store.push(ident, [punch_op(6)])[0]["status"] == "APPLIED"


def test_punch_id_reuse_is_rejected(store, enroll):
    _, _, ident = enroll()
    pid = str(uuid.uuid4())
    assert store.push(ident, [punch_op(1, punch_id=pid)])[0]["status"] == "APPLIED"
    assert store.push(ident, [punch_op(2, punch_id=pid)])[0]["code"] == "PUNCH_ID_REUSED"


def test_revoked_device_cannot_write(store, enroll):
    _, _, ident = enroll()
    store.set_device_status("tenant-a", ident.device_id, "revoked")
    with pytest.raises(Unauthorized):
        store.push(ident, [punch_op(1)])
    assert store.pull(ident, 0)["changes"] == []


def test_concurrent_workers_same_op_produce_one_effect(store, enroll):
    """Two sync workers (e.g. foreground + background) race on the same outbox entry."""
    _, _, ident = enroll()
    op = punch_op(1)
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        return store.push(ident, [op])[0]
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda _: worker(), range(8)))
    assert sorted(statuses(results)).count("APPLIED") == 1
    assert {r["rev"] for r in results} == {1}
    assert len(store.pull(ident, 0)["changes"]) == 1


def test_concurrent_devices_same_location_get_unique_contiguous_revisions(store, enroll):
    devices = [enroll()[2] for _ in range(4)]

    def run(ident):
        return [store.push(ident, [punch_op(seq, "e101" if seq % 2 else "e100")])[0] for seq in range(1, 6)]
    with ThreadPoolExecutor(4) as pool:
        results = [r for rs in pool.map(run, devices) for r in rs]
    assert statuses(results).count("APPLIED") == 20
    revs = sorted(r["rev"] for r in results)
    assert revs == list(range(1, 21))
    pulled = store.pull(devices[0], 0, limit=500)["changes"]
    assert [c["rev"] for c in pulled] == list(range(1, 21))
    # Same employee punched from several devices concurrently: state version counts every punch.
    state = store.get("TENANT#tenant-a", "EMPSTATE#e100")
    assert state["version"] == 8  # seq 2 and 4 on each of 4 devices


def test_pull_pagination(store, enroll):
    _, _, ident = enroll()
    store.push(ident, [punch_op(i) for i in range(1, 8)])
    cursor, seen = 0, []
    while True:
        page = store.pull(ident, cursor, limit=3)
        seen += [c["rev"] for c in page["changes"]]
        cursor = page["cursor"]
        if not page["has_more"] and not page["changes"]:
            break
    assert seen == list(range(1, 8))


def test_clock_skew_flags_are_persisted(store, enroll, clock):
    _, _, ident = enroll()
    r = store.push(ident, [punch_op(1, device_time=clock.now - timedelta(hours=3), offset_ms=3 * 3600 * 1000),
                           punch_op(2, punch_type="CLOCK_OUT", device_time=clock.now + timedelta(days=2))])
    assert "CLOCK_SKEW_CORRECTED" in r[0]["flags"]
    assert "FUTURE_TIME" in r[1]["flags"]
    change = store.pull(ident, 0)["changes"][1]
    assert change["effective_time"] == r[1]["server_time"]  # clamped; raw device_time retained
    assert change["device_time"].startswith(str((clock.now + timedelta(days=2)).year))
