"""R6: employee status vs concurrent punch application, with independent database connections.

STATUS: NOT RUN. Written, not yet executed.

Determinism: instead of sleeping and hoping for an interleaving, each test drives one side to a known point
(an uncommitted UPDATE holding the row lock, or a punch paused inside its transaction) and then checks the other
side through pg_stat_activity / lock_timeout.
"""
import threading
import time

import psycopg
import pytest

from clockapi.inbound import apply_message
from conftest import TEST_DB, capture, device, needs_pg, punch, rows

pytestmark = needs_pg


def wait_until_blocked_on_lock(pattern: str, timeout: float = 10.0) -> None:
    """Poll from a third connection until a backend runs a statement matching `pattern` and waits on a lock."""
    deadline = time.monotonic() + timeout
    with psycopg.connect(TEST_DB, autocommit=True) as observer:
        while time.monotonic() < deadline:
            if observer.execute("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query ILIKE %s",
                                (pattern,)).fetchone():
                return
            time.sleep(0.05)
    raise AssertionError(f"no backend blocked on a lock running {pattern!r}")


def test_deactivation_committed_first_is_seen_by_the_waiting_punch(clocks, db):
    """Invariant: a punch that reaches the employee row while a deactivation holds it waits, then decides on the
    committed (inactive) status: no attendance effect, EMPLOYEE_INACTIVE review."""
    me = device(db)
    deactivator = psycopg.connect(TEST_DB)                     # independent connection, explicit transaction
    deactivator.execute("UPDATE employees SET status='inactive' WHERE tenant_id='tenant-a' AND location_id='loc-a1' "
                        "AND employee_id='e100'")              # row lock held, not committed
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("r", clocks.apply_batch(me, [punch(1, capture=capture(me))])[0]))
    t.start()
    try:
        wait_until_blocked_on_lock("%FROM employees%FOR SHARE%")
        assert t.is_alive()                                     # still waiting: nothing decided on stale state
        deactivator.commit()
    finally:
        deactivator.close()
    t.join(10)
    assert (out["r"]["status"], out["r"]["code"]) == ("QUARANTINED", "EMPLOYEE_INACTIVE")
    assert rows(db, "SELECT 1 FROM actual_clocks") == [] and rows(db, "SELECT 1 FROM punches") == []


def test_deactivation_waits_for_an_in_flight_punch(clocks, db, monkeypatch):
    """Invariant: once a punch holds the employee row, a deactivation cannot commit underneath it; the punch commits
    on the status it read, and the deactivation applies afterwards."""
    me = device(db)
    reached, release = threading.Event(), threading.Event()
    real = clocks._clocks

    def paused(*a, **k):                                        # called after the employee row lock is taken
        reached.set()
        assert release.wait(10)
        return real(*a, **k)

    monkeypatch.setattr(clocks, "_clocks", paused)
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("r", clocks.apply_batch(me, [punch(1, capture=capture(me))])[0]))
    t.start()
    assert reached.wait(10)
    with psycopg.connect(TEST_DB) as deactivator:
        deactivator.execute("SET lock_timeout = '500ms'")
        with pytest.raises(psycopg.errors.LockNotAvailable):
            deactivator.execute("UPDATE employees SET status='inactive' WHERE tenant_id='tenant-a' "
                                "AND location_id='loc-a1' AND employee_id='e100'")
        deactivator.rollback()
        release.set()
        t.join(10)
        assert out["r"]["status"] == "ACCEPTED"
        deactivator.execute("UPDATE employees SET status='inactive' WHERE tenant_id='tenant-a' "
                            "AND location_id='loc-a1' AND employee_id='e100'")
        deactivator.commit()
    assert len(rows(db, "SELECT 1 FROM actual_clocks WHERE employee_id='e100'")) == 1


def test_inbound_upserts_and_punches_do_not_deadlock(clocks, db):
    """Invariant: the documented lock order has no cycle with the inbound adapter (which locks several employee rows
    in one transaction and takes no advisory lock). Every worker finishes and none sees DeadlockDetected."""
    me = device(db)
    errors, barrier = [], threading.Barrier(6)

    def punches(emp):
        barrier.wait()
        try:
            for i in range(5):
                clocks.apply_batch(me, [punch(i + 1, emp, "BREAK_START" if i % 2 else "CLOCK_IN", capture=capture(me))])
        except Exception as exc:  # noqa: BLE001 - any error fails the test below
            errors.append(exc)

    def upsert(tag):
        barrier.wait()
        try:
            for i in range(5):
                apply_message(db, f"dl-{tag}-{i}", {"code": "EMPLOYEE-UPSERT", "data": {
                    "user_id": "u", "employee_id": "e100", "entries": [{"brand_id": "loc-a1", "group_id": "tenant-a"}]}})
                apply_message(db, f"dl2-{tag}-{i}", {"code": "EMPLOYEE-UPSERT", "data": {
                    "user_id": "u", "employee_id": "e101", "entries": [{"brand_id": "loc-a1", "group_id": "tenant-a"}]}})
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    workers = [threading.Thread(target=punches, args=(e,)) for e in ("e100", "e101", "e100", "e101")]
    workers += [threading.Thread(target=upsert, args=(n,)) for n in ("a", "b")]
    [w.start() for w in workers]
    [w.join(30) for w in workers]
    assert not any(w.is_alive() for w in workers), "a worker is stuck"
    assert not errors, errors
