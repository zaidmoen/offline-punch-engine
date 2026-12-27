"""Pure domain rules: effective time and clock decisions (no database)."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from clockapi.domain import Clock, PunchPayload, decide, effective_time

T0 = datetime(2026, 12, 16, 9, 0, tzinfo=timezone.utc)
W = timedelta(seconds=120)


def apply(clocks: dict, kind: str, t: datetime):
    """Mini in-memory store applying decisions the way ClockService does."""
    d = decide(kind, t, list(clocks.values()), W)
    for cid, f in d.updates.items():
        c = clocks[cid]
        clocks[cid] = Clock(cid, f.get("clock_in", c.clock_in), f.get("clock_out", c.clock_out),
                            f.get("status", c.status), tuple(f.get("breaks", c.breaks)),
                            c.has_open_conflict or bool(d.conflict and d.conflict["resolution"] == "NEEDS_USER_ACTION"))
    if d.new_clock:
        n = d.new_clock
        clocks[n["id"]] = Clock(n["id"], n.get("clock_in"), n.get("clock_out"), n["status"])
    return d


def test_clock_in_then_out():
    c = {}
    assert apply(c, "CLOCK_IN", T0).new_clock["status"] == "OPEN"
    d = apply(c, "CLOCK_OUT", T0 + timedelta(hours=8))
    (clock,) = c.values()
    assert d.outcome == "APPLIED" and clock.status == "CLOSED" and clock.clock_out == T0 + timedelta(hours=8)


def test_duplicate_clock_in_from_two_devices_is_order_independent():
    a, b = T0, T0 + timedelta(seconds=40)
    first, second = {}, {}
    apply(first, "CLOCK_IN", a); d1 = apply(first, "CLOCK_IN", b)
    apply(second, "CLOCK_IN", b); d2 = apply(second, "CLOCK_IN", a)
    assert [x.clock_in for x in first.values()] == [a] == [x.clock_in for x in second.values()]
    assert d1.conflict["resolution"] == d2.conflict["resolution"] == "AUTO_RESOLVED"
    assert d1.outcome == "SUPERSEDED" and d2.outcome == "APPLIED"


def test_double_in_needs_user_action():
    c = {}
    apply(c, "CLOCK_IN", T0)
    d = apply(c, "CLOCK_IN", T0 + timedelta(hours=3))
    assert d.conflict["resolution"] == "NEEDS_USER_ACTION" and d.conflict["attribute"] == "actual_clock.clock_out"
    assert sorted(x.status for x in c.values()) == ["NEEDS_REVIEW", "OPEN"]


def test_orphan_clock_out_needs_user_action():
    c = {}
    d = apply(c, "CLOCK_OUT", T0)
    assert d.outcome == "NEEDS_REVIEW" and d.conflict["attribute"] == "actual_clock.clock_in"


def test_late_offline_shift_arriving_after_a_newer_shift():
    c = {}
    apply(c, "CLOCK_IN", T0 + timedelta(hours=5))           # online device, afternoon
    d_in = apply(c, "CLOCK_IN", T0)                           # offline device, morning, arrives later
    assert d_in.new_clock["status"] == "NEEDS_REVIEW" and "OUT_OF_ORDER" in d_in.flags
    d_out = apply(c, "CLOCK_OUT", T0 + timedelta(hours=4))   # its clock-out closes the morning clock
    assert c[d_out.clock_id].clock_in == T0 and c[d_out.clock_id].status == "CLOSED"
    assert [x for x in c.values() if x.status == "OPEN"][0].clock_in == T0 + timedelta(hours=5)


def test_breaks_attach_to_covering_clock_and_dedupe():
    c = {}
    apply(c, "CLOCK_IN", T0)
    apply(c, "BREAK_START", T0 + timedelta(hours=2))
    assert apply(c, "BREAK_START", T0 + timedelta(hours=2, seconds=30)).outcome == "SUPERSEDED"
    apply(c, "BREAK_END", T0 + timedelta(hours=2, minutes=30))
    (clock,) = c.values()
    assert len(clock.breaks) == 1 and clock.breaks[0]["end"] is not None
    assert apply(c, "BREAK_END", T0 + timedelta(hours=5)).outcome == "NEEDS_REVIEW"


def test_effective_time_rules():
    now = T0
    p = lambda dt, off=None: PunchPayload(punch_id=uuid4(), employee_id="e1", punch_type="CLOCK_IN",
                                          device_time=dt, clock_offset_ms=off)
    eff, flags = effective_time(p(now + timedelta(hours=1)), now, 300, 72 * 3600)
    assert eff == now and flags == ["FUTURE_TIME"]
    eff, flags = effective_time(p(now - timedelta(minutes=20), 600_000), now, 300, 72 * 3600)
    assert eff == now - timedelta(minutes=10) and flags == ["CLOCK_SKEW_CORRECTED"]
    _, flags = effective_time(p(now - timedelta(days=4)), now, 300, 72 * 3600)
    assert flags == ["LATE_SYNC"]


# ------------------------------------------------------------------------------------------- Phase 1 (NOT RUN)
from clockapi.domain import (CAPTURE_SCOPE_FOREIGN, CAPTURE_SCOPE_UNKNOWN, SCOPE_MISMATCH, CaptureContext,  # noqa: E402
                             PunchOp, canonical_hash, op_hash, scope_decision)

LEGACY_WIRE = {"op_id": "6f1c1b0e-0000-4000-8000-000000000001", "seq": 1,
               "payload": {"punch_id": "6f1c1b0e-0000-4000-8000-000000000002", "employee_id": "e1",
                           "punch_type": "CLOCK_IN", "device_time": "2026-12-16T09:00:00Z"}}


def test_legacy_op_hash_is_unchanged_by_phase_1():
    """Invariant: processed_ops.request_hash of ops stored before Phase 1 still matches on retry. The expected value
    is the pre-Phase-1 serialization written out by hand (no `capture` key; clock_offset_ms null)."""
    pre_phase_1 = {"op_id": LEGACY_WIRE["op_id"], "seq": 1,
                   "payload": {**LEGACY_WIRE["payload"], "clock_offset_ms": None}}
    assert op_hash(PunchOp.model_validate(LEGACY_WIRE)) == canonical_hash(pre_phase_1)


def test_capture_changes_the_hash_so_it_cannot_be_swapped_under_one_op_id():
    """Invariant: capture metadata is part of the idempotency fingerprint (same op_id + other capture => reuse)."""
    a = PunchOp.model_validate({**LEGACY_WIRE, "capture": {"tenant_id": "t", "location_id": "l1"}})
    b = PunchOp.model_validate({**LEGACY_WIRE, "capture": {"tenant_id": "t", "location_id": "l2"}})
    assert len({op_hash(a), op_hash(b), op_hash(PunchOp.model_validate(LEGACY_WIRE))}) == 3


def test_scope_decision_never_widens_scope():
    """Invariant: client-supplied capture can only prevent application; the authenticated scope is the only one
    an op is ever applied in."""
    created, now = T0 - timedelta(days=7), T0
    cap = lambda t, l: CaptureContext(tenant_id=t, location_id=l)
    d = lambda c, changed=None, at=now, policy="stable_device", complete=True: scope_decision(
        c, "ta", "l1", created, changed, at, policy, 300, complete)
    assert d(cap("ta", "l1")) is None
    assert d(cap("ta", "l2")) == SCOPE_MISMATCH
    assert d(cap("tb", "l1")) == CAPTURE_SCOPE_FOREIGN                     # same location id, other tenant
    assert d(None) is None                                                  # legacy, device never moved
    assert d(None, changed=now - timedelta(hours=1)) == CAPTURE_SCOPE_UNKNOWN
    assert d(None, at=created - timedelta(days=1)) == CAPTURE_SCOPE_UNKNOWN # older than the device identity
    assert d(None, policy="quarantine") == CAPTURE_SCOPE_UNKNOWN
    assert d(None, complete=False) == CAPTURE_SCOPE_UNKNOWN                 # R5: pre-migration history unknown
    assert d(None, policy="anything-else") == CAPTURE_SCOPE_UNKNOWN         # unknown policy fails closed
    assert scope_decision(None, "ta", "l1", created, None, now, "quarantine", 300) == CAPTURE_SCOPE_UNKNOWN  # defaults
    assert d(cap("ta", "l1"), changed=now - timedelta(hours=1)) is None     # stamped capture decides, not history
