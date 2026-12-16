"""Pure punch-domain rules (no I/O): wire models, effective time, and how a punch changes actual clocks.

A punch is an immutable observation. The server never drops a valid punch because it arrives late or out of
order: an employee who really clocked in while the tablet was offline must not lose that record. Instead the
server derives an effective time, attaches it to an actual clock, and records a conflict when two observations
disagree.

The conflict rules below are POC rules, written so they are deterministic regardless of arrival order. The
production rules live in the existing ActualClockConflictResolverLambda and must be ported, not replaced by
these (see docs/postgres-powersync/assumptions.md).
"""
from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"
MAX_BATCH = 100
MAX_OFFSET_MS = 10 * 24 * 3600 * 1000
PunchType = Literal["CLOCK_IN", "CLOCK_OUT", "BREAK_START", "BREAK_END"]


class PunchPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    punch_id: UUID
    employee_id: str = Field(pattern=ID_PATTERN)
    punch_type: PunchType
    device_time: datetime
    # server_time - device_time measured by the client at its last successful sync, if known.
    clock_offset_ms: int | None = Field(default=None, ge=-MAX_OFFSET_MS, le=MAX_OFFSET_MS, strict=True)

    @field_validator("device_time")
    @classmethod
    def offset_required(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("timezone offset required")
        return value


class PunchOp(BaseModel):
    """One queued client mutation. op_id is the idempotency key; seq is the device's local order (diagnostic)."""
    model_config = ConfigDict(extra="forbid")  # a client-supplied tenant/location/device is rejected outright
    op_id: UUID
    seq: int = Field(gt=0, le=2**53, strict=True)
    payload: PunchPayload


@dataclass(frozen=True)
class Identity:
    """Server-side identity. Built only from a verified token plus server-side records."""
    tenant_id: str
    location_id: str
    device_id: str
    session_id: str


def canonical_hash(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def op_hash(op: PunchOp) -> str:
    return canonical_hash(op.model_dump(mode="json"))


def iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def effective_time(p: PunchPayload, server_now: datetime, max_skew_s: int, late_sync_s: int) -> tuple[datetime, list[str]]:
    flags: list[str] = []
    eff = p.device_time
    if p.clock_offset_ms is not None:
        eff = eff + timedelta(milliseconds=p.clock_offset_ms)
        if abs(p.clock_offset_ms) > max_skew_s * 1000:
            flags.append("CLOCK_SKEW_CORRECTED")
    if eff > server_now + timedelta(seconds=max_skew_s):
        flags.append("FUTURE_TIME")  # device clock cannot be trusted; receive time is the honest bound
        eff = server_now
    if server_now - eff > timedelta(seconds=late_sync_s):
        flags.append("LATE_SYNC")
    return eff.astimezone(timezone.utc), flags


# ---------------------------------------------------------------------------------------------- clock rules
@dataclass(frozen=True)
class Clock:
    id: str
    clock_in: datetime | None
    clock_out: datetime | None
    status: str
    breaks: tuple[dict, ...] = ()
    has_open_conflict: bool = False


@dataclass
class Decision:
    outcome: Literal["APPLIED", "SUPERSEDED", "NEEDS_REVIEW"]
    clock_id: str | None
    flags: list[str] = field(default_factory=list)
    new_clock: dict | None = None               # fields for INSERT
    updates: dict[str, dict] = field(default_factory=dict)  # clock_id -> changed fields
    conflict: dict | None = None                # {clock_id, attribute, existing, incoming, resolution, resolved, reason}


def _new_id() -> str:
    return str(uuid.uuid4())


def decide(kind: str, t: datetime, clocks: list[Clock], window: timedelta) -> Decision:
    """Apply one punch at effective time `t` to the employee's clocks at this location (any order of arrival)."""
    later_exists = any(c.clock_in and c.clock_in > t for c in clocks)
    open_clock = next((c for c in clocks if c.status == "OPEN"), None)

    if kind == "CLOCK_IN":
        dup = next((c for c in clocks if c.clock_in and abs(c.clock_in - t) <= window), None)
        if dup:  # same clock-in seen twice (two devices, or a re-punch): keep the earliest observation
            earliest = min(dup.clock_in, t)
            d = Decision("APPLIED" if t < dup.clock_in else "SUPERSEDED", dup.id, ["DUPLICATE_CLOCK_IN"])
            if t < dup.clock_in:
                d.updates[dup.id] = {"clock_in": t}
            d.conflict = {"clock_id": dup.id, "attribute": "actual_clock.clock_in", "existing": dup.clock_in,
                          "incoming": t, "resolution": "AUTO_RESOLVED", "resolved": earliest,
                          "reason": "duplicate clock-in within window; earliest observation kept"}
            return d
        if open_clock and t > open_clock.clock_in:  # still clocked in: the previous shift has no clock-out
            new_id = _new_id()
            d = Decision("APPLIED", new_id, ["DOUBLE_IN"], new_clock={"id": new_id, "clock_in": t, "status": "OPEN"})
            d.updates[open_clock.id] = {"status": "NEEDS_REVIEW"}
            d.conflict = {"clock_id": open_clock.id, "attribute": "actual_clock.clock_out", "existing": None,
                          "incoming": None, "resolution": "NEEDS_USER_ACTION", "resolved": None,
                          "reason": "clock-in while previous clock is open; previous clock-out missing"}
            return d
        new_id = _new_id()
        status = "NEEDS_REVIEW" if (later_exists or open_clock) else "OPEN"  # historical (late) shift
        flags = ["OUT_OF_ORDER"] if status == "NEEDS_REVIEW" else []
        return Decision("APPLIED", new_id, flags, new_clock={"id": new_id, "clock_in": t, "status": status})

    if kind == "CLOCK_OUT":
        dup = next((c for c in clocks if c.clock_out and abs(c.clock_out - t) <= window), None)
        if dup:
            earliest = min(dup.clock_out, t)
            d = Decision("APPLIED" if t < dup.clock_out else "SUPERSEDED", dup.id, ["DUPLICATE_CLOCK_OUT"])
            if t < dup.clock_out and (dup.clock_in is None or t >= dup.clock_in):
                d.updates[dup.id] = {"clock_out": t}
            d.conflict = {"clock_id": dup.id, "attribute": "actual_clock.clock_out", "existing": dup.clock_out,
                          "incoming": t, "resolution": "AUTO_RESOLVED", "resolved": earliest,
                          "reason": "duplicate clock-out within window; earliest observation kept"}
            return d
        candidates = [c for c in clocks if c.clock_out is None and c.clock_in and c.clock_in <= t]
        if candidates:
            c = max(candidates, key=lambda x: x.clock_in)
            status = "NEEDS_REVIEW" if c.has_open_conflict else "CLOSED"
            return Decision("APPLIED", c.id, [], updates={c.id: {"clock_out": t, "status": status}})
        new_id = _new_id()  # clock-out with no matching clock-in: keep it, ask a manager
        d = Decision("NEEDS_REVIEW", new_id, ["ORPHAN_OUT"],
                     new_clock={"id": new_id, "clock_out": t, "status": "NEEDS_REVIEW"})
        d.conflict = {"clock_id": new_id, "attribute": "actual_clock.clock_in", "existing": None, "incoming": None,
                      "resolution": "NEEDS_USER_ACTION", "resolved": None, "reason": "clock-out without clock-in"}
        return d

    # BREAK_START / BREAK_END: attach to the clock that covers t.
    covering = [c for c in clocks if c.clock_in and c.clock_in <= t and (c.clock_out is None or c.clock_out >= t)]
    if not covering:
        return Decision("NEEDS_REVIEW", None, ["BREAK_OUTSIDE_CLOCK"])
    c = max(covering, key=lambda x: x.clock_in)
    breaks = [dict(b) for b in c.breaks]
    key = "start" if kind == "BREAK_START" else "end"
    if any(b.get(key) and abs(datetime.fromisoformat(b[key]) - t) <= window for b in breaks):
        return Decision("SUPERSEDED", c.id, ["DUPLICATE_BREAK"])
    if kind == "BREAK_START":
        breaks.append({"id": _new_id(), "start": iso(t), "end": None})
    else:
        open_breaks = [b for b in breaks if b.get("end") is None and b.get("start") and datetime.fromisoformat(b["start"]) <= t]
        if not open_breaks:
            return Decision("NEEDS_REVIEW", c.id, ["BREAK_END_WITHOUT_START"])
        open_breaks[-1]["end"] = iso(t)
    return Decision("APPLIED", c.id, [], updates={c.id: {"breaks": breaks}})
