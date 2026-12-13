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
    report = {"checked_at": datetime.now(timezone.utc).isoformat(), "feeds": [], "missing_total": 0,
              "unexpected_total": 0, "repaired": 0}
    with projector.connect() as conn:
        for tenant, location, head in store.feeds():
            revs = {r[0] for r in conn.execute("SELECT rev FROM punches WHERE tenant_id=%s AND location_id=%s",
                                               (tenant, location)).fetchall()}
            missing = sorted(set(range(1, head + 1)) - revs)
            unexpected = sorted(r for r in revs if r > head)
            report["feeds"].append({"tenant_id": tenant, "location_id": location, "dynamodb_head_rev": head,
                                    "projected": len(revs), "missing_revs": missing[:50],
                                    "missing_count": len(missing), "unexpected_revs": unexpected[:50]})
            report["missing_total"] += len(missing)
            report["unexpected_total"] += len(unexpected)
            if repair and missing:
                items = [store.journal_item(tenant, location, r) for r in missing]
                report["repaired"] += projector.project_items([i for i in items if i])
    return report


def status(store: Store, projector: Projector) -> dict:
    """Projection health: revision lag per feed, stream time lag, parked poison events."""
    with projector.connect() as conn:
        marks = {(t, l): (c, m) for t, l, c, m in conn.execute(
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
