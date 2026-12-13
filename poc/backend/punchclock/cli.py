"""Operator CLI: python -m punchclock.cli <command>. Synthetic data only."""
from __future__ import annotations

import argparse
import json
import logging
import os

from .auth import AuthService, KeyRing
from .config import Settings
from .projection import Projector
from .reconcile import backfill, reconcile, status
from .store import Store
from .streams import StreamConsumer

# Synthetic fixtures: two tenants so isolation can be demonstrated. No real identifiers.
SEED = {
    "tenant-a": {"org": "org-a1", "locations": ["loc-a1", "loc-a2"],
                 "employees": {"e100": ["loc-a1"], "e101": ["loc-a1", "loc-a2"]}},
    "tenant-b": {"org": "org-b1", "locations": ["loc-b1"], "employees": {"e200": ["loc-b1"]}},
}


def seed(store: Store) -> None:
    for tenant, spec in SEED.items():
        for loc in spec["locations"]:
            store.upsert_location(tenant, spec["org"], loc)
        for emp, locs in spec["employees"].items():
            store.upsert_employee(tenant, emp, locs)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init")
    sub.add_parser("seed")
    e = sub.add_parser("enrollment-code")
    e.add_argument("--tenant", default="tenant-a")
    e.add_argument("--location", default="loc-a1")
    e.add_argument("--kind", default="kiosk")
    e.add_argument("--employee")
    sub.add_parser("run-cdc")
    sub.add_parser("backfill")
    r = sub.add_parser("reconcile")
    r.add_argument("--repair", action="store_true")
    sub.add_parser("status")
    sub.add_parser("reset-checkpoints")
    args = p.parse_args(argv)

    s = Settings.from_env()
    store = Store(s)
    projector = Projector(s.projection_dsn) if s.projection_dsn else None
    if args.cmd == "init":
        arn = store.create_table()
        if projector:
            projector.init_schema()
        print(json.dumps({"table": s.table, "stream_arn": arn}))
    elif args.cmd == "seed":
        seed(store)
        print("seeded synthetic tenants: " + ", ".join(SEED))
    elif args.cmd == "enrollment-code":
        auth = AuthService(s, store, KeyRing.from_dir(s.key_dir))
        print(auth.create_enrollment_code(args.tenant, args.location, args.kind, args.employee))
    elif args.cmd == "run-cdc":
        arn = store.create_table()
        projector.init_schema()
        metrics = None
        if os.getenv("CDC_METRICS_PORT"):
            from prometheus_client import start_http_server

            from .observability import CdcMetrics
            metrics = CdcMetrics()
            start_http_server(int(os.environ["CDC_METRICS_PORT"]), registry=metrics.registry)
        StreamConsumer(s, projector, arn, metrics=metrics).run_forever()
    elif args.cmd == "backfill":
        print(json.dumps({"projected": backfill(store, projector)}))
    elif args.cmd == "reconcile":
        print(json.dumps(reconcile(store, projector, repair=args.repair), indent=2))
    elif args.cmd == "status":
        print(json.dumps(status(store, projector), indent=2, default=str))
    elif args.cmd == "reset-checkpoints":
        projector.reset_checkpoints()
        print("checkpoints cleared; next run-cdc replays retained stream records (idempotent)")


if __name__ == "__main__":
    main()
