"""Backfill, reconciliation and lag reporting between DynamoDB (truth) and the PostgreSQL projection.

Reconciliation compares each location feed's DynamoDB head revision with the projected revisions.
DynamoDB revisions are gap-free by construction (conditional counter in the same transaction as
the journal item), so any missing revision in PostgreSQL is a projection defect, and any row in
PostgreSQL that does not exist in DynamoDB is an integrity violation (it must never happen
because nothing but the projector writes there).
"""
from __future__ import annotations

from datetime import datetime, timezone

from .projection import Projector
from .store import Store


def backfill(store: Store, projector: Projector) -> int:
    """Initial load / full rebuild. Idempotent; safe to run while the stream consumer runs."""
    return projector.project_items(store.scan_journal())


def reconcile(store: Store, projector: Projector, repair: bool = False) -> dict:
    """Compare the projection with the authoritative journal, feed by feed.

    missing     revisions in DynamoDB but not in PostgreSQL        -> repairable from DynamoDB
    unexpected  revisions in PostgreSQL above the DynamoDB head     -> operator rebuild
    conflicting same revision, different punch_id on each side      -> operator rebuild
    A conflict or unexpected row means the projection no longer matches its source (for example
    the authoritative table was restored or reset). Derived rows are never silently rewritten:
    the fix is truncate + backfill, which rebuilds them from DynamoDB.
    """
    report = {"checked_at": datetime.now(timezone.utc).isoformat(), "feeds": [], "missing_total": 0,
              "unexpected_total": 0, "conflicting_total": 0, "repaired": 0}
    with projector.connect() as conn:
        for tenant, location, head in store.feeds():
            projected = dict(conn.execute("SELECT rev, id FROM punches WHERE tenant_id=%s AND location_id=%s",
                                          (tenant, location)).fetchall())
            authoritative = store.journal_punch_ids(tenant, location)
            missing = sorted(set(range(1, head + 1)) - set(projected))
            unexpected = sorted(r for r in projected if r > head)
            conflicting = sorted(r for r, pid in projected.items()
                                 if r in authoritative and authoritative[r] != pid)
            report["feeds"].append({"tenant_id": tenant, "location_id": location, "dynamodb_head_rev": head,
                                    "projected": len(projected), "missing_revs": missing[:50],
                                    "missing_count": len(missing), "unexpected_revs": unexpected[:50],
                                    "conflicting_revs": conflicting[:50]})
            report["missing_total"] += len(missing)
            report["unexpected_total"] += len(unexpected)
            report["conflicting_total"] += len(conflicting)
            if repair and missing:
                items = [store.journal_item(tenant, location, r) for r in missing]
                report["repaired"] += projector.project_items([i for i in items if i])
    report["action"] = ("rebuild projection: truncate + backfill" if report["unexpected_total"]
                        or report["conflicting_total"] else None)
    return report


def status(store: Store, projector: Projector) -> dict:
    """Projection health: revision lag per feed, stream time lag, parked poison events."""
    with projector.connect() as conn:
        marks = {(t, loc): (c, m) for t, loc, c, m in conn.execute(
            "SELECT tenant_id,location_id,contiguous_rev,max_rev FROM projection_watermarks").fetchall()}
        progress = conn.execute("SELECT shard_id,last_approx_created_at,last_applied_at,records_applied "
                                "FROM cdc_progress").fetchall()
        parked = conn.execute("SELECT count(*) FROM cdc_dead_letters WHERE status='PARKED'").fetchone()[0]
    feeds = []
    for tenant, location, head in store.feeds():
        contiguous, max_rev = marks.get((tenant, location), (0, 0))
        feeds.append({"tenant_id": tenant, "location_id": location, "dynamodb_head_rev": head,
                      "projected_contiguous_rev": contiguous, "projected_max_rev": max_rev,
                      "rev_lag": head - contiguous})
    now = datetime.now(timezone.utc)
    shards = [{"shard_id": s, "seconds_since_last_record_created": (now - c).total_seconds() if c else None,
               "last_applied_at": a.isoformat() if a else None, "records_applied": n} for s, c, a, n in progress]
    return {"feeds": feeds, "max_rev_lag": max((f["rev_lag"] for f in feeds), default=0),
            "shards": shards, "parked_poison_events": parked}
