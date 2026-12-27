"""Outbound integration messages, shaped after the payloads visible in the existing architecture diagram.

Only fields the backend actually knows are filled. Fields visible in the diagram whose derivation is not documented
(e.g. clock_in_action.reason, time_status, tips, break category/payment_mode) are emitted as null and listed in
docs/postgres-powersync/assumptions.md, rather than invented.

Topics are the existing SNS topics:
  actual-clock-app-sync-lambda-notification  (today published by ActualClockAppSyncLambda from the AppSync DB stream)
  actual-clock-conflict-notification         (today published by ActualClockConflictResolverLambda)
Both are consumed by the existing "Lpm Updates" queue, which stays unchanged.
"""
from __future__ import annotations

from .domain import iso

APP_SYNC_TOPIC = "actual-clock-app-sync-lambda-notification"
CONFLICT_TOPIC = "actual-clock-conflict-notification"
APP_SYNC_CODE = "ACTUAL-CLOCK-APP-SYNC-LAMBDA-001"
CONFLICT_CODE = "ACTUAL-CLOCK-CONFLICT-001"


def _action(source: str | None) -> dict | None:
    return None if source is None else {"source": source, "reason": None, "time_status": None}


def actual_clock_message(clock: dict, employee: dict | None) -> dict:
    day = clock["clock_in"] or clock["clock_out"]
    return {
        "code": APP_SYNC_CODE,
        "data": {
            "group_id": clock["tenant_id"], "brand_id": clock["location_id"],
            "employee_id": clock["employee_id"], "user_id": (employee or {}).get("user_id"),
            "clock_id": clock["id"], "version": clock["version"], "status": clock["status"],
            "clock": {
                "date": day.date().isoformat() if day else None,
                "clock_in": iso(clock["clock_in"]), "clock_in_action": _action(clock["clock_in_source"]),
                "clock_out": iso(clock["clock_out"]), "clock_out_action": _action(clock["clock_out_source"]),
                "shift_id": clock["shift_id"], "position": clock["position"],
                "breaks": [{"break_id": b.get("id"), "start_time": b.get("start"), "end_time": b.get("end"),
                            "status": "RUNNING" if b.get("end") is None else "ENDED",
                            "category": None, "payment_mode": None} for b in clock["breaks"]],
            },
        },
    }


def conflict_message(conflict: dict, clock: dict, employee: dict | None) -> dict:
    day = clock["clock_in"] or clock["clock_out"]
    return {
        "code": CONFLICT_CODE,
        "data": {
            "date": day.date().isoformat() if day else None,
            "group_id": clock["tenant_id"], "brand_id": clock["location_id"],
            "employee_id": clock["employee_id"], "user_id": (employee or {}).get("user_id"),
            "shift_id": clock["shift_id"], "clock_id": clock["id"], "position": clock["position"],
            "conflict_id": conflict["id"], "resolution": conflict["resolution"],
            "resolved_value": iso(conflict.get("resolved_value")),
            "conflicts": [{"attribute": conflict["attribute"], "break_id": None,
                           "values": conflict["candidates"]}],
        },
    }
