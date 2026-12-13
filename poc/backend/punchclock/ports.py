"""Ports: the contracts the sync use cases depend on (dependency inversion).

Only seams that have, or are tested with, more than one implementation are declared here.
The DynamoDB adapter (`store.Store`) satisfies `PunchJournal` and `Directory` structurally;
`notifications.NotificationHub` satisfies `ChangePublisher`. The transactional unit of work
(one TransactWriteItems per punch) stays inside the adapter on purpose: splitting it across
ports would make atomicity depend on callers.
"""
from __future__ import annotations

from typing import Any, Protocol

from .domain import Identity


class PunchJournal(Protocol):
    """Authoritative, append-only punch journal with idempotent writes and gap-free revisions."""

    def push(self, ident: Identity, raw_ops: list[Any], trace_id: str | None = None) -> list[dict]: ...

    def pull(self, ident: Identity, cursor: int, limit: int = 200) -> dict: ...

    def head_rev(self, tenant: str, location: str) -> int: ...


class Directory(Protocol):
    """Server-side employee directory used for per-punch authorization."""

    def employee(self, tenant: str, employee: str) -> dict | None: ...


class ChangePublisher(Protocol):
    """Tells interested clients that a feed advanced. A hint only: clients still pull by revision."""

    def publish(self, tenant: str, location: str, rev: int) -> None: ...


class NullPublisher:
    def publish(self, tenant: str, location: str, rev: int) -> None:
        return None
