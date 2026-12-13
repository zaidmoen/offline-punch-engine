"""Per-punch authorization, separated from persistence.

Authentication (who is calling) lives in auth.py; this module decides whether that caller may
record a punch for a given employee. It reads only server-side records, never client claims
beyond the verified token.
"""
from __future__ import annotations

from .domain import Identity, PushOp
from .ports import Directory


class PunchAuthorizer:
    def __init__(self, directory: Directory):
        self.directory = directory

    def authorize(self, ident: Identity, op: PushOp) -> str | None:
        """Return a rejection code, or None when the punch is allowed."""
        emp = self.directory.employee(ident.tenant_id, op.payload.employee_id)
        if not emp or emp.get("status") != "active":
            return "EMPLOYEE_NOT_FOUND"  # identical code for other-tenant and unknown employees
        if ident.location_id not in (emp.get("locations") or []):
            return "EMPLOYEE_NOT_AT_LOCATION"
        if ident.device_kind == "personal" and op.payload.employee_id != ident.employee_id:
            return "EMPLOYEE_MISMATCH"
        return None
