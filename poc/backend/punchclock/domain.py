"""Pure punch-domain rules: wire models, identity, clock-skew handling and anomaly flags.

A punch is an immutable observation. The server never rejects a punch because of its time
or because it is out of sequence with the employee's state: an employee who really clocked
in while the tablet was offline must not lose that record. Instead the server derives an
effective time and attaches review flags. Only authorization/validation failures reject.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"
MAX_BATCH = 100
MAX_OFFSET_MS = 10 * 24 * 3600 * 1000


class PunchPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    punch_id: UUID
    employee_id: str = Field(pattern=ID_PATTERN)
    punch_type: Literal["CLOCK_IN", "CLOCK_OUT"]
    device_time: datetime
    # server_time - device_time measured by the client at its last successful sync, if known.
    clock_offset_ms: int | None = Field(default=None, ge=-MAX_OFFSET_MS, le=MAX_OFFSET_MS, strict=True)

    @field_validator("device_time")
    @classmethod
    def offset_required(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("timezone offset required")
        return value


class PushOp(BaseModel):
    """One durable outbox entry. op_id is the idempotency key; seq is the device FIFO position."""
    model_config = ConfigDict(extra="forbid")
    op_id: UUID
    seq: int = Field(gt=0, le=2**53, strict=True)
    type: Literal["PUNCH"]
    payload: PunchPayload


@dataclass(frozen=True)
class Identity:
    """Server-side identity. Built only from a verified token plus server-side records."""
    tenant_id: str
    org_id: str
    location_id: str
    device_id: str
    device_kind: Literal["kiosk", "personal"]
    session_id: str
    employee_id: str | None = None


def canonical_hash(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def op_hash(op: PushOp) -> str:
    return canonical_hash(op.model_dump(mode="json"))


@dataclass(frozen=True)
class EmployeeState:
    status: Literal["IN", "OUT"] = "OUT"
    last_in: datetime | None = None
    last_effective: datetime | None = None
    version: int = 0


@dataclass(frozen=True)
class Decision:
    effective_time: datetime
    flags: tuple[str, ...]
    next_state: EmployeeState


def iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def decide(payload: PunchPayload, state: EmployeeState, server_now: datetime,
           max_skew_seconds: int = 300, late_sync_seconds: int = 72 * 3600) -> Decision:
    flags: list[str] = []
    effective = payload.device_time
    if payload.clock_offset_ms is not None:
        effective = effective + timedelta(milliseconds=payload.clock_offset_ms)
        if abs(payload.clock_offset_ms) > max_skew_seconds * 1000:
            flags.append("CLOCK_SKEW_CORRECTED")
    if effective > server_now + timedelta(seconds=max_skew_seconds):
        # The device clock cannot be trusted; the server receive time is the only honest bound.
        flags.append("FUTURE_TIME")
        effective = server_now
    if server_now - effective > timedelta(seconds=late_sync_seconds):
        flags.append("LATE_SYNC")
    if state.last_effective and effective < state.last_effective:
        flags.append("OUT_OF_ORDER")

    if payload.punch_type == "CLOCK_IN":
        if state.status == "IN":
            flags.append("DOUBLE_IN")
        nxt = EmployeeState("IN", effective, _max(state.last_effective, effective), state.version + 1)
    else:
        if state.status != "IN":
            flags.append("ORPHAN_OUT")
        elif state.last_in and effective < state.last_in:
            flags.append("NEGATIVE_DURATION")
        nxt = EmployeeState("OUT", None, _max(state.last_effective, effective), state.version + 1)
    return Decision(effective, tuple(flags), nxt)


def _max(a: datetime | None, b: datetime) -> datetime:
    return b if a is None or b > a else a
