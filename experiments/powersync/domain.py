from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field, field_validator

class Command(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: UUID
    record_id: UUID
    employee_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    action: Literal["CLOCK_IN", "CLOCK_OUT"]
    wall_time: datetime
    expected_version: int = Field(ge=0, le=2147483646, strict=True)
    seq: int = Field(gt=0, le=2147483647, strict=True)

    @field_validator("wall_time")
    @classmethod
    def offset_required(cls, value):
        if value.utcoffset() is None:
            raise ValueError("timezone offset required")
        return value

@dataclass(frozen=True)
class Device:
    tenant_id: str
    location_id: str
    device_id: str

def decide(command: Command, current: dict | None):
    version = int(current["version"]) if current else 0
    if current and current["employee_id"] != command.employee_id:
        return "REJECTED", "employee_mismatch", version, None
    if command.expected_version != version:
        return "CONFLICT", "version_mismatch", version, None
    if command.action == "CLOCK_IN":
        if current:
            return "REJECTED", "already_exists", version, None
        return "ACCEPTED", "", 1, {"clock_in": command.wall_time.isoformat(), "clock_out": None}
    if not current or current["clock_out"] is not None:
        return "REJECTED", "no_open_record", version, None
    if command.wall_time < datetime.fromisoformat(current["clock_in"]):
        return "REJECTED", "clock_anomaly", version, None
    return "ACCEPTED", "", version + 1, {"clock_in": current["clock_in"], "clock_out": command.wall_time.isoformat()}
