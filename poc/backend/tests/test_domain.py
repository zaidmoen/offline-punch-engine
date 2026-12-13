"""Pure domain rules: clock skew, anomaly flags (property-based where useful)."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from hypothesis import given, settings, strategies as st
from pydantic import ValidationError

from punchclock.domain import EmployeeState, PunchPayload, PushOp, decide, op_hash

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)


def payload(t="CLOCK_IN", at=NOW, offset=None):
    return PunchPayload(punch_id=uuid4(), employee_id="e100", punch_type=t, device_time=at, clock_offset_ms=offset)


def test_clock_in_then_out_has_no_flags():
    d1 = decide(payload("CLOCK_IN", NOW - timedelta(hours=8)), EmployeeState(), NOW)
    d2 = decide(payload("CLOCK_OUT", NOW), d1.next_state, NOW)
    assert d1.flags == () and d2.flags == ()
    assert d2.next_state.status == "OUT" and d2.next_state.version == 2


def test_anomalies_are_flagged_not_rejected():
    assert "DOUBLE_IN" in decide(payload("CLOCK_IN"), EmployeeState("IN", NOW, NOW, 1), NOW).flags
    assert "ORPHAN_OUT" in decide(payload("CLOCK_OUT"), EmployeeState(), NOW).flags
    neg = decide(payload("CLOCK_OUT", NOW - timedelta(hours=1)), EmployeeState("IN", NOW, NOW, 1), NOW)
    assert {"NEGATIVE_DURATION", "OUT_OF_ORDER"} <= set(neg.flags)


def test_clock_skew_corrected_with_measured_offset():
    # Device clock 2h behind the server; client measured offset +2h at last sync.
    device_time = NOW - timedelta(hours=2)
    d = decide(payload(at=device_time, offset=2 * 3600 * 1000), EmployeeState(), NOW)
    assert d.effective_time == NOW and "CLOCK_SKEW_CORRECTED" in d.flags


def test_future_device_time_is_clamped_to_server_time():
    d = decide(payload(at=NOW + timedelta(days=1)), EmployeeState(), NOW)
    assert d.effective_time == NOW and "FUTURE_TIME" in d.flags


def test_late_sync_flag():
    assert "LATE_SYNC" in decide(payload(at=NOW - timedelta(days=4)), EmployeeState(), NOW).flags


def test_wire_validation():
    with pytest.raises(ValidationError):  # naive timestamps are ambiguous across timezones
        PunchPayload(punch_id=uuid4(), employee_id="e100", punch_type="CLOCK_IN", device_time=datetime(2026, 1, 1))
    with pytest.raises(ValidationError):  # tenant identifiers are never accepted from the client
        PushOp.model_validate({"op_id": str(uuid4()), "seq": 1, "type": "PUNCH", "tenant_id": "tenant-b",
                               "payload": payload().model_dump(mode="json")})


def test_op_hash_is_stable_and_payload_sensitive():
    op = PushOp(op_id=uuid4(), seq=1, type="PUNCH", payload=payload())
    same = PushOp.model_validate(op.model_dump(mode="json"))
    assert op_hash(op) == op_hash(same)
    changed = op.model_copy(update={"payload": op.payload.model_copy(update={"employee_id": "e101"})})
    assert op_hash(changed) != op_hash(op)


@settings(max_examples=300, deadline=None)
@given(st.lists(st.tuples(st.sampled_from(["CLOCK_IN", "CLOCK_OUT"]), st.integers(-10**7, 10**7)), max_size=30))
def test_state_machine_invariants(events):
    """Property: any punch sequence yields a state whose version counts punches, whose status matches the
    last punch, and whose last_effective is the max effective time seen. No punch is ever dropped."""
    state, max_eff = EmployeeState(), None
    for kind, delta in events:
        d = decide(payload(kind, NOW + timedelta(seconds=delta / 1000)), state, NOW + timedelta(days=1))
        max_eff = d.effective_time if max_eff is None else max(max_eff, d.effective_time)
        state = d.next_state
    assert state.version == len(events)
    if events:
        assert state.status == ("IN" if events[-1][0] == "CLOCK_IN" else "OUT")
        assert state.last_effective == max_eff
