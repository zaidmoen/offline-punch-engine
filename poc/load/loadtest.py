"""Reproducible load harness for the punch API (local stack; DynamoDB Local is an emulator).

Each virtual device behaves like the real client: stable op_ids and FIFO seq, batches of up to
`batch` ops, full-jitter backoff on network errors, honours Retry-After on 429/503, re-sends
RETRY / NOT_ATTEMPTED ops with the same op_id. After the run the harness verifies correctness
(every op acknowledged exactly once, gap-free journal) before reporting any number.

    python load/loadtest.py --scenario hot-location
    python load/loadtest.py --devices 50 --locations 10 --punches 20 --batch 5

Synthetic tenants only (load-<run id>). Results: load/results/<scenario>-<run>.json
Committed runs: results/matrix-run1 (all scenarios), results/ab-run2 (controlled A/B), results/notify.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

from punchclock.config import Settings  # noqa: E402
from punchclock.store import Store  # noqa: E402

API = os.getenv("API_URL", "http://127.0.0.1:18080")
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "local-admin-key-not-a-secret")}

SCENARIOS = {
    "devices-10": dict(devices=10, locations=5, punches=20, batch=5),
    "devices-50": dict(devices=50, locations=10, punches=20, batch=5),
    "devices-100": dict(devices=100, locations=10, punches=20, batch=5),
    "devices-500": dict(devices=500, locations=50, punches=4, batch=4),
    "hot-location": dict(devices=50, locations=1, punches=20, batch=1),
    "shift-change-burst": dict(devices=100, locations=10, punches=2, batch=2),
    "reconnect-storm": dict(devices=50, locations=10, punches=100, batch=50),
    "duplicate-submissions": dict(devices=20, locations=5, punches=20, batch=5, duplicate_rate=0.3),
}


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    return round(s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))], 1)


class ResourceSampler(threading.Thread):
    """Samples `docker stats` for the API and DynamoDB containers while the run is in progress."""

    def __init__(self, containers=("punchclock-poc-api-1", "punchclock-poc-dynamodb-1")):
        super().__init__(daemon=True)
        self.containers, self.samples, self.stop_flag = containers, {c: [] for c in containers}, threading.Event()

    def run(self):
        while not self.stop_flag.is_set():
            try:
                out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}} {{.MemUsage}}",
                                      *self.containers], capture_output=True, text=True, timeout=10).stdout
                for line in out.splitlines():
                    name, cpu, mem = line.split(" ", 2)
                    self.samples[name].append((float(cpu.rstrip("%")), mem.split(" / ")[0]))
            except Exception:  # noqa: BLE001 - sampling is best effort; the report says when it is missing
                pass
            self.stop_flag.wait(1.0)

    def summary(self):
        out = {}
        for name, s in self.samples.items():
            if s:
                out[name] = {"cpu_percent_max": max(c for c, _ in s), "cpu_percent_mean": round(statistics.mean(c for c, _ in s), 1),
                             "mem_last": s[-1][1], "samples": len(s)}
        return out


def metric_values(text: str) -> dict[str, float]:
    values: dict[str, float] = {}
    for line in text.splitlines():
        if line.startswith("#") or " " not in line:
            continue
        key, value = line.rsplit(" ", 1)
        try:
            values[key] = float(value)
        except ValueError:
            pass
    return values


def seed_directory(tenant: str, locations: int, devices: int) -> list[tuple[str, list[str]]]:
    """Synthetic locations with 4 employees each (written straight to DynamoDB Local, as the admin seed does)."""
    store = Store(replace(Settings.from_env(), dynamodb_endpoint=os.getenv("DYNAMODB_ENDPOINT", "http://127.0.0.1:18000")))
    out = []
    for i in range(locations):
        loc = f"loc-{i}"
        store.upsert_location(tenant, "org-load", loc)
        emps = [f"e{i}x{k}" for k in range(4)]
        for e in emps:
            store.upsert_employee(tenant, e, [loc])
        out.append((loc, emps))
    return out


class Device:
    def __init__(self, client: httpx.AsyncClient, location: str, employees: list[str], punches: int, batch: int,
                 duplicate_rate: float, rng: random.Random):
        self.client, self.location, self.batch, self.dup, self.rng = client, location, batch, duplicate_rate, rng
        self.ops = [{"op_id": str(uuid.uuid4()), "seq": n + 1, "type": "PUNCH",
                     "payload": {"punch_id": str(uuid.uuid4()), "employee_id": rng.choice(employees),
                                 "punch_type": "CLOCK_IN" if n % 2 == 0 else "CLOCK_OUT",
                                 "device_time": datetime.now(timezone.utc).isoformat()}} for n in range(punches)]
        self.acked: dict[str, dict] = {}
        self.latencies: list[float] = []
        self.requests = self.retries = self.errors = self.rate_limited = self.unavailable = 0
        self.statuses: dict[str, int] = {}
        self.finished_at: float | None = None
        self.token = ""

    async def enroll(self, tenant: str):
        r = await self.client.post("/v1/admin/enrollment-codes", headers=ADMIN, json={"tenant_id": tenant, "location_id": self.location})
        code = r.json()["enrollment_code"]
        r = await self.client.post("/v1/auth/enroll", json={"enrollment_code": code, "device_label": "load"})
        self.token = r.json()["access_token"]

    async def run(self, start: float):
        failures = 0
        while len(self.acked) < len(self.ops):
            pending = [o for o in self.ops if o["op_id"] not in self.acked][: self.batch]
            t0 = time.perf_counter()
            try:
                send = [self.client.post("/v1/sync/push", json={"ops": pending}, headers={"Authorization": "Bearer " + self.token})]
                if self.dup and self.rng.random() < self.dup:  # a proxy or a second worker replays the same request
                    send.append(self.client.post("/v1/sync/push", json={"ops": pending},
                                                 headers={"Authorization": "Bearer " + self.token}))
                responses = await asyncio.gather(*send, return_exceptions=True)
            except Exception:  # noqa: BLE001
                responses = [None]
            self.requests += len(send)
            r = responses[0]
            if not isinstance(r, httpx.Response):
                self.errors += 1
                failures += 1
                await asyncio.sleep(self.rng.uniform(0, min(5.0, 0.2 * 2 ** failures)))
                continue
            self.latencies.append((time.perf_counter() - t0) * 1000)
            if r.status_code in (429, 503):
                self.rate_limited += r.status_code == 429
                self.unavailable += r.status_code == 503
                failures += 1
                await asyncio.sleep(float(r.headers.get("retry-after", "1")) * self.rng.uniform(1.0, 1.5))
                continue
            r.raise_for_status()
            deferred = False
            for res in r.json()["results"]:
                self.statuses[res["status"]] = self.statuses.get(res["status"], 0) + 1
                if res["status"] in ("APPLIED", "DUPLICATE", "REJECTED"):
                    self.acked.setdefault(res["op_id"], res)
                else:
                    deferred = True
            if deferred:
                self.retries += 1
                failures += 1
                await asyncio.sleep(self.rng.uniform(0, min(5.0, 0.05 * 2 ** failures)))
            else:
                failures = 0
        self.finished_at = time.perf_counter() - start


async def run(cfg: dict, label: str) -> dict:
    rng = random.Random(cfg.get("seed", 42))
    run_id = uuid.uuid4().hex[:8]
    tenant = f"load-{run_id}"
    directory = seed_directory(tenant, cfg["locations"], cfg["devices"])
    limits = httpx.Limits(max_connections=min(cfg["devices"] * 2, 1000), max_keepalive_connections=200)
    async with httpx.AsyncClient(base_url=API, timeout=httpx.Timeout(60), limits=limits) as client:
        devices = [Device(client, *directory[i % len(directory)], cfg["punches"], cfg["batch"], cfg.get("duplicate_rate", 0),
                          random.Random(rng.random())) for i in range(cfg["devices"])]
        for i in range(0, len(devices), 50):
            await asyncio.gather(*(d.enroll(tenant) for d in devices[i:i + 50]))
        before = metric_values((await client.get("/metrics")).text)
        sampler = ResourceSampler()
        sampler.start()
        start = time.perf_counter()
        await asyncio.gather(*(d.run(start) for d in devices))  # every device starts at once (burst)
        wall = time.perf_counter() - start
        sampler.stop_flag.set()
        after = metric_values((await client.get("/metrics")).text)
        integrity = (await client.get("/v1/admin/integrity", headers=ADMIN)).json()
    # ---------------------------------------------------------------- correctness before numbers
    total_ops = sum(len(d.ops) for d in devices)
    applied = [res for d in devices for res in d.acked.values() if res["status"] in ("APPLIED", "DUPLICATE")]
    revs_by_location: dict[str, list[int]] = {}
    for d in devices:
        revs_by_location.setdefault(d.location, []).extend(res["rev"] for res in d.acked.values() if "rev" in res)
    exact_once = all(len(v) == len(set(v)) == max(v, default=0) for v in revs_by_location.values())
    latencies = [x for d in devices for x in d.latencies]

    def delta(key: str) -> float:
        return round(after.get(key, 0) - before.get(key, 0), 1)
    result = {
        "scenario": label, "config": cfg, "run_id": run_id, "environment": "local Docker: DynamoDB Local 2.6.0, 1 uvicorn worker",
        "correctness": {"ops": total_ops, "acknowledged": sum(len(d.acked) for d in devices),
                        "applied_or_duplicate": len(applied),
                        "rejected": sum(1 for d in devices for r in d.acked.values() if r["status"] == "REJECTED"),
                        "every_op_exactly_once_gap_free": exact_once,
                        "journal_feeds_with_gaps": integrity["feeds_with_gaps"]},
        "wall_seconds": round(wall, 2),
        "throughput_ops_per_second": round(total_ops / wall, 1),
        "requests": sum(d.requests for d in devices),
        "request_latency_ms": {"p50": pct(latencies, 50), "p95": pct(latencies, 95), "p99": pct(latencies, 99), "max": pct(latencies, 100)},
        "drain_seconds": {"p50": pct([d.finished_at for d in devices], 50), "max": pct([d.finished_at for d in devices], 100)},
        "client_retries_after_deferral": sum(d.retries for d in devices),
        "retry_amplification": round(sum(d.requests for d in devices) / max(1, sum(-(-len(d.ops) // d.batch) for d in devices)), 2),
        "http_429": sum(d.rate_limited for d in devices), "http_503": sum(d.unavailable for d in devices),
        "network_errors": sum(d.errors for d in devices),
        "result_statuses": {k: sum(d.statuses.get(k, 0) for d in devices) for k in ("APPLIED", "DUPLICATE", "REJECTED", "RETRY", "NOT_ATTEMPTED")},
        "server_contention_retries": delta("punch_contention_retries_total"),
        "server_resources": sampler.summary(),
    }
    out = Path(__file__).parent / "results"
    out.mkdir(exist_ok=True)
    (out / f"{label}-{run_id}.json").write_text(json.dumps(result, indent=2))
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--label")
    for k in ("devices", "locations", "punches", "batch"):
        ap.add_argument("--" + k, type=int)
    ap.add_argument("--duplicate-rate", type=float)
    a = ap.parse_args()
    cfg = dict(SCENARIOS.get(a.scenario, {"devices": 10, "locations": 5, "punches": 20, "batch": 5}))
    for k in ("devices", "locations", "punches", "batch"):
        if getattr(a, k) is not None:
            cfg[k] = getattr(a, k)
    if a.duplicate_rate is not None:
        cfg["duplicate_rate"] = a.duplicate_rate
    result = asyncio.run(run(cfg, a.label or a.scenario or "custom"))
    print(json.dumps(result, indent=2))
    if not (result["correctness"]["every_op_exactly_once_gap_free"] and result["correctness"]["journal_feeds_with_gaps"] == 0
            and result["correctness"]["acknowledged"] == result["correctness"]["ops"]):
        sys.exit("CORRECTNESS VIOLATION: numbers above are not valid")


if __name__ == "__main__":
    main()
