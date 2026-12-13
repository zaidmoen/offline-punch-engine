"""Application layer: the push and pull use cases.

The HTTP layer parses requests and maps errors; the store owns the atomic write. This class is
the orchestration in between: commit, observe, notify, and (Option B only) wait for the
projection. It depends on ports, so tests can run it with fakes and the store can be replaced.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Protocol

from .domain import Identity
from .observability import Metrics, TraceContext, log_event
from .ports import ChangePublisher, NullPublisher, PunchJournal

log = logging.getLogger("punchclock.sync")


class ProjectionGate(Protocol):
    def is_projected(self, punch_ids: list[str]) -> set[str]: ...


class SyncService:
    def __init__(self, journal: PunchJournal, metrics: Metrics, publisher: ChangePublisher | None = None,
                 projection: ProjectionGate | None = None):
        self.journal = journal
        self.metrics = metrics
        self.publisher = publisher or NullPublisher()
        self.projection = projection

    def push(self, ident: Identity, ops: list[dict[str, Any]], trace: TraceContext,
             wait_projection_ms: int = 0) -> list[dict]:
        results = self.journal.push(ident, ops, trace.trace_id)
        newest = 0
        for raw, r in zip(ops, results, strict=False):
            self.metrics.op_results.labels(r["status"], r.get("code") or "").inc()
            seq = raw.get("seq") if isinstance(raw, dict) else None
            log_event(log, "op_result", op_id=r.get("op_id"), status=r["status"], code=r.get("code"),
                      rev=r.get("rev"), device_id=ident.device_id, tenant_id=ident.tenant_id,
                      location_id=ident.location_id, seq=seq)
            if r["status"] == "APPLIED":
                newest = max(newest, r["rev"])
        if newest:
            self.publisher.publish(ident.tenant_id, ident.location_id, newest)
        if wait_projection_ms and self.projection:
            self._wait_for_projection(results, wait_projection_ms)
        return results

    def pull(self, ident: Identity, cursor: int, limit: int) -> dict:
        page = self.journal.pull(ident, cursor, limit)
        self.metrics.pull_changes.observe(len(page["changes"]))
        log_event(log, "pull", device_id=ident.device_id, tenant_id=ident.tenant_id, location_id=ident.location_id,
                  cursor=cursor, next_cursor=page["cursor"], changes=len(page["changes"]), has_more=page["has_more"])
        return page

    def _wait_for_projection(self, results: list[dict], wait_ms: int) -> None:
        """Option B only: block until committed punches are visible in PostgreSQL (or time out)."""
        pending = {r["punch_id"] for r in results if r["status"] in ("APPLIED", "DUPLICATE")}
        deadline = time.monotonic() + wait_ms / 1000
        seen: set[str] = set()
        while True:
            seen |= self.projection.is_projected(sorted(pending - seen))
            if seen >= pending or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        for r in results:
            if r["status"] in ("APPLIED", "DUPLICATE"):
                r["projected"] = r["punch_id"] in seen
