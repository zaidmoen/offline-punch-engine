"""Shadow synchronization: replay one synthetic event log through two implementations and compare.

    SIMULATED EVIDENCE ONLY. There is no AppSync in this repository. `ReferenceModel` is a small,
    explicit model of a DataStore-style path (client-generated ids, conditional create, arrival-order
    last-writer-wins status). It is NOT a real AppSync integration and its results are not production
    migration evidence. In a real migration the same comparator reads a sanitized export of the
    legacy store instead of this model.

Safety: the candidate (the real Store, i.e. the new write path) writes only to an isolated table
named `shadow_<run>` that is created for the run and deleted afterwards. The harness refuses to run
against any other table, so it cannot produce a duplicate authoritative write.

    python shadow/shadow_replay.py --seed 7 --devices 12 --punches 40

Reports missing ops, duplicate effects, ordering differences and final-state differences, both
between the two implementations and against the ground truth that only the generator knows.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

from punchclock.config import Settings  # noqa: E402
from punchclock.domain import Identity  # noqa: E402
from punchclock.store import Store  # noqa: E402

TENANT, ORG = "shadow-tenant", "shadow-org"


# --------------------------------------------------------------------------------------- event log
@dataclass
class Punch:
    punch_id: str
    op_id: str
    device: str
    location: str
    seq: int
    employee: str
    punch_type: str
    true_time: datetime


@dataclass
class Delivery:
    """One upload attempt reaching the server (duplicates and late arrivals included)."""
    arrival: float
    punch: Punch


@dataclass
class EventLog:
    punches: list[Punch] = field(default_factory=list)
    deliveries: list[Delivery] = field(default_factory=list)


def generate(seed: int, devices: int, locations: int, punches_per_device: int, duplicate_rate: float) -> EventLog:
    """Devices go offline for random windows, then upload their FIFO queue; responses are lost at
    `duplicate_rate`, so the same op is delivered again later. Arrival order across devices
    therefore differs from true event order, exactly as in the field."""
    rng = random.Random(seed)
    log = EventLog()
    t0 = datetime(2026, 1, 5, 6, 0, tzinfo=timezone.utc)
    for d in range(devices):
        loc = f"loc-{d % locations}"
        emps = [f"emp-{d % locations}-{k}" for k in range(3)]
        state = {e: "OUT" for e in emps}
        now, offline_until = t0 + timedelta(minutes=rng.randint(0, 30)), 0.0
        clock, last_arrival = 0.0, 0.0
        for seq in range(1, punches_per_device + 1):
            emp = rng.choice(emps)
            kind = "CLOCK_OUT" if state[emp] == "IN" else "CLOCK_IN"
            state[emp] = "IN" if kind == "CLOCK_IN" else "OUT"
            now += timedelta(minutes=rng.randint(1, 45))
            p = Punch(str(uuid.uuid4()), str(uuid.uuid4()), f"dev-{d}", loc, seq, emp, kind, now)
            log.punches.append(p)
            clock += rng.uniform(1, 60)
            if rng.random() < 0.15:  # goes offline: this and following punches wait
                offline_until = clock + rng.uniform(600, 7200)
            # The outbox is FIFO: a device's first delivery of op n+1 never precedes op n.
            arrival = max(clock, offline_until, last_arrival + 0.001) + rng.uniform(0, 5)
            last_arrival = arrival
            log.deliveries.append(Delivery(arrival, p))
            if rng.random() < duplicate_rate:  # response lost: the device re-sends later
                log.deliveries.append(Delivery(arrival + rng.uniform(1, 900), p))
    log.deliveries.sort(key=lambda x: x.arrival)
    return log


# --------------------------------------------------------------------------------------- implementations
class ReferenceModel:
    """Model of a DataStore-style path (see module docstring). Not AppSync."""

    def __init__(self):
        self.records: dict[str, dict] = {}
        self.order: list[str] = []
        self.status: dict[str, str] = {}

    def apply(self, d: Delivery) -> None:
        p = d.punch
        if p.punch_id in self.records:  # conditional create on a client id: duplicate ignored
            return
        self.records[p.punch_id] = {"employee": p.employee, "type": p.punch_type}
        self.order.append(p.punch_id)
        self.status[p.employee] = "IN" if p.punch_type == "CLOCK_IN" else "OUT"  # last arrival wins


class Candidate:
    """The real DynamoDB write path (Store.push) on an isolated shadow table."""

    def __init__(self, table: str):
        if not table.startswith("shadow_"):
            raise SystemExit(f"refusing to write to '{table}': shadow runs use isolated shadow_* tables only")
        base = Settings.from_env()
        if table == base.table:
            raise SystemExit("refusing to write to the authoritative table")
        self.store = Store(replace(base, table=table, dynamodb_endpoint=os.getenv("DYNAMODB_ENDPOINT", "http://127.0.0.1:18000")))
        self.store.create_table()
        self.devices: set[str] = set()

    def seed(self, log: EventLog) -> None:
        locs = {p.location for p in log.punches}
        for loc in locs:
            self.store.upsert_location(TENANT, ORG, loc)
        for e in {(p.employee, p.location) for p in log.punches}:
            self.store.upsert_employee(TENANT, e[0], [e[1]])
        for p in log.punches:
            if p.device not in self.devices:
                self.devices.add(p.device)
                self.store.put({"pk": f"TENANT#{TENANT}", "sk": f"DEVICE#{p.device}", "kind": "device", "tenant_id": TENANT,
                                "org_id": ORG, "location_id": p.location, "device_kind": "kiosk", "status": "active", "last_seq": 0})

    def apply(self, d: Delivery) -> dict:
        p = d.punch
        ident = Identity(TENANT, ORG, p.location, p.device, "kiosk", "shadow-session")
        op = {"op_id": p.op_id, "seq": p.seq, "type": "PUNCH",
              "payload": {"punch_id": p.punch_id, "employee_id": p.employee, "punch_type": p.punch_type,
                          "device_time": p.true_time.isoformat(), "clock_offset_ms": 0}}
        return self.store.push(ident, [op])[0]

    def journal(self) -> list[dict]:
        return list(self.store.scan_journal())

    def employee_status(self, employee: str) -> str | None:
        item = self.store.get(f"TENANT#{TENANT}", f"EMPSTATE#{employee}")
        return item["status"] if item else None

    def drop(self) -> None:
        self.store.db.delete_table(TableName=self.store.s.table)


# --------------------------------------------------------------------------------------- comparison
def inversions(sequence: list[str], truth_rank: dict[str, int]) -> int:
    ranks = [truth_rank[x] for x in sequence]
    return sum(1 for i in range(len(ranks)) for j in range(i + 1, len(ranks)) if ranks[i] > ranks[j])


def compare(log: EventLog, ref: ReferenceModel, cand: Candidate, results: list[dict]) -> dict:
    expected = {p.punch_id: p for p in log.punches}
    journal = cand.journal()
    cand_ids = [j["punch_id"] for j in journal]
    truth = {}
    for p in sorted(log.punches, key=lambda x: (x.true_time, x.punch_id)):  # ties broken identically everywhere
        truth[p.employee] = "IN" if p.punch_type == "CLOCK_IN" else "OUT"
    rank = {p.punch_id: i for i, p in enumerate(sorted(log.punches, key=lambda x: (x.true_time, x.punch_id)))}
    by_emp_ref: dict[str, list[str]] = {}
    for pid in ref.order:
        by_emp_ref.setdefault(expected[pid].employee, []).append(pid)
    by_emp_cand_arrival: dict[str, list[str]] = {}
    by_emp_cand_effective: dict[str, list[str]] = {}
    flagged = {j["punch_id"] for j in journal if "OUT_OF_ORDER" in j.get("flags", [])}
    for j in sorted(journal, key=lambda x: (x["location_id"], x["rev"])):
        by_emp_cand_arrival.setdefault(j["employee_id"], []).append(j["punch_id"])
    for j in sorted(journal, key=lambda x: (datetime.fromisoformat(x["effective_time"].replace("Z", "+00:00")), x["punch_id"])):
        by_emp_cand_effective.setdefault(j["employee_id"], []).append(j["punch_id"])
    state_diff_ref = sorted(e for e in truth if ref.status.get(e) != truth[e])
    state_diff_cand = sorted(e for e in truth if cand.employee_status(e) != truth[e])
    cand_state_diff_flagged = [e for e in state_diff_cand if any(pid in flagged for pid in by_emp_cand_arrival.get(e, []))]
    statuses: dict[str, int] = {}
    for r in results:
        statuses[r["status"]] = statuses.get(r["status"], 0) + 1
    return {
        "events": {"punches": len(log.punches), "deliveries": len(log.deliveries),
                   "redeliveries": len(log.deliveries) - len(log.punches)},
        "candidate_results": statuses,
        "missing": {"reference": sorted(set(expected) - set(ref.records))[:20], "candidate": sorted(set(expected) - set(cand_ids))[:20]},
        "duplicate_effects": {"reference": len(ref.order) - len(set(ref.order)), "candidate": len(cand_ids) - len(set(cand_ids))},
        "unexpected": {"reference": len(set(ref.records) - set(expected)), "candidate": len(set(cand_ids) - set(expected))},
        "ordering_inversions_vs_truth": {
            "reference_arrival_order": sum(inversions(v, rank) for v in by_emp_ref.values()),
            "candidate_revision_order": sum(inversions(v, rank) for v in by_emp_cand_arrival.values()),
            "candidate_effective_time_order": sum(inversions(v, rank) for v in by_emp_cand_effective.values()),
        },
        "implementations_disagree_on_order": sum(1 for e in by_emp_ref if by_emp_ref[e] != by_emp_cand_arrival.get(e)),
        "final_state_differs_from_truth": {"reference": len(state_diff_ref), "candidate": len(state_diff_cand),
                                           "candidate_with_out_of_order_flag": len(cand_state_diff_flagged)},
        "final_state_reference_vs_candidate": sum(1 for e in truth if ref.status.get(e) != cand.employee_status(e)),
        "out_of_order_flags_raised": len(flagged),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--devices", type=int, default=12)
    ap.add_argument("--locations", type=int, default=3)
    ap.add_argument("--punches", type=int, default=40)
    ap.add_argument("--duplicate-rate", type=float, default=0.2)
    ap.add_argument("--keep", action="store_true", help="keep the shadow table for inspection")
    a = ap.parse_args()
    log = generate(a.seed, a.devices, a.locations, a.punches, a.duplicate_rate)
    ref = ReferenceModel()
    cand = Candidate(f"shadow_{uuid.uuid4().hex[:10]}")
    try:
        cand.seed(log)
        results = []
        for d in log.deliveries:
            ref.apply(d)
            results.append(cand.apply(d))
        report = compare(log, ref, cand, results)
    finally:
        if not a.keep:
            cand.drop()
    report = {"simulated": True, "note": "reference = explicit DataStore-style model, not AppSync", "seed": a.seed, **report}
    out = Path(__file__).parent / "reports"
    out.mkdir(exist_ok=True)
    (out / f"shadow-seed{a.seed}.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    ok = not report["missing"]["candidate"] and report["duplicate_effects"]["candidate"] == 0
    sys.exit(0 if ok else "candidate lost or duplicated punches")


if __name__ == "__main__":
    main()
