"""Polling vs event-driven read path: request volume and freshness under the same workload.

W watcher devices at one location want to see a writer's punches. The writer commits one punch
every `interval` seconds. Modes:
  poll-<s>     each watcher pulls every <s> seconds (Phase I behaviour)
  sse          each watcher holds GET /v1/sync/events and pulls when a revision above its cursor
               arrives (plus a 300 s safety-net poll)
  sse-debounce as sse, but at most one notification-driven pull per watcher every 2 s
               (a burst of commits becomes one pull)
  sse-lossy    as sse, but the client drops 50% of `changed` events and polls every 10 s as the
               safety net: shows that lost notifications delay data but never lose it
Measured: watcher HTTP requests (pulls + stream connects), and per (punch, watcher) the time from
the writer's acknowledgment to the watcher having the punch locally. Local stack only.

    python load/notify_vs_poll.py --watchers 20 --punches 30 --interval 1
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys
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


def pct(v, p):
    s = sorted(v)
    return round(s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))], 1) if s else None


async def enroll(client, tenant, loc):
    code = (await client.post("/v1/admin/enrollment-codes", headers=ADMIN, json={"tenant_id": tenant, "location_id": loc})).json()
    r = await client.post("/v1/auth/enroll", json={"enrollment_code": code["enrollment_code"], "device_label": "nvp"})
    return {"Authorization": "Bearer " + r.json()["access_token"]}


class Watcher:
    def __init__(self, client, headers, seen_at: dict):
        self.client, self.h, self.seen_at = client, headers, seen_at
        self.cursor, self.requests = 0, 0
        self.pull_scheduled, self.last_pull = False, 0.0
        self.lock = asyncio.Lock()

    async def pull(self):
        async with self.lock:  # single-flight per device, as in the real coordinator
            while True:
                self.requests += 1
                page = (await self.client.get(f"/v1/sync/pull?cursor={self.cursor}", headers=self.h)).json()
                now = time.perf_counter()
                for c in page["changes"]:
                    self.seen_at.setdefault((c["rev"], id(self)), now)
                self.cursor = page["cursor"]
                if not page["has_more"]:
                    return

    async def poll(self, every: float, stop: asyncio.Event):
        await asyncio.sleep(random.uniform(0, every))
        while not stop.is_set():
            await self.pull()
            try:
                await asyncio.wait_for(stop.wait(), every)
            except TimeoutError:
                pass

    async def debounced_pull(self, debounce: float):
        if self.pull_scheduled:
            return
        self.pull_scheduled = True
        wait = max(0.0, self.last_pull + debounce - time.perf_counter())
        await asyncio.sleep(wait)
        self.pull_scheduled = False
        self.last_pull = time.perf_counter()
        await self.pull()

    async def sse(self, stop: asyncio.Event, drop: float, fallback: float, debounce: float = 0.0):
        poller = asyncio.create_task(self.poll(fallback, stop))
        while not stop.is_set():
            self.requests += 1  # the stream connect counts as a request
            try:
                async with self.client.stream("GET", "/v1/sync/events", headers=self.h, timeout=None) as r:
                    event = None
                    async for line in r.aiter_lines():
                        if stop.is_set():
                            break
                        if line.startswith("event: "):
                            event = line[7:]
                        elif line.startswith("data: ") and event in ("hello", "changed"):
                            rev = json.loads(line[6:])["rev"]
                            if event == "changed" and random.random() < drop:
                                continue  # notification lost
                            if rev > self.cursor:
                                asyncio.create_task(self.debounced_pull(debounce) if debounce else self.pull())
            except httpx.HTTPError:
                await asyncio.sleep(0.5)
        poller.cancel()


async def run(mode: str, watchers: int, punches: int, interval: float) -> dict:
    tenant, loc = f"nvp-{uuid.uuid4().hex[:6]}", "loc-0"
    store = Store(replace(Settings.from_env(), dynamodb_endpoint=os.getenv("DYNAMODB_ENDPOINT", "http://127.0.0.1:18000")))
    store.upsert_location(tenant, "org", loc)
    store.upsert_employee(tenant, "e1", [loc])
    seen_at: dict = {}
    acked_at: dict[int, float] = {}
    async with httpx.AsyncClient(base_url=API, timeout=30, limits=httpx.Limits(max_connections=watchers * 3 + 10)) as client:
        writer = await enroll(client, tenant, loc)
        ws = [Watcher(client, await enroll(client, tenant, loc), seen_at) for _ in range(watchers)]
        stop = asyncio.Event()
        if mode.startswith("poll-"):
            tasks = [asyncio.create_task(w.poll(float(mode[5:]), stop)) for w in ws]
        else:
            lossy = mode == "sse-lossy"
            debounce = 2.0 if mode == "sse-debounce" else 0.0
            tasks = [asyncio.create_task(w.sse(stop, 0.5 if lossy else 0.0, 10.0 if lossy else 300.0, debounce)) for w in ws]
        await asyncio.sleep(1.0)  # let streams connect
        baseline_requests = sum(w.requests for w in ws)
        started = time.perf_counter()
        for seq in range(1, punches + 1):
            op = {"op_id": str(uuid.uuid4()), "seq": seq, "type": "PUNCH",
                  "payload": {"punch_id": str(uuid.uuid4()), "employee_id": "e1", "punch_type": "CLOCK_IN" if seq % 2 else "CLOCK_OUT",
                              "device_time": datetime.now(timezone.utc).isoformat()}}
            res = (await client.post("/v1/sync/push", json={"ops": [op]}, headers=writer)).json()["results"][0]
            acked_at[res["rev"]] = time.perf_counter()
            await asyncio.sleep(interval)
        deadline = time.perf_counter() + 30
        while time.perf_counter() < deadline and len(seen_at) < punches * watchers:
            await asyncio.sleep(0.1)
        window = time.perf_counter() - started
        stop.set()
        for t in tasks:
            t.cancel()
        requests = sum(w.requests for w in ws) - baseline_requests
    delays = [(seen_at[(rev, wid)] - acked_at[rev]) * 1000 for (rev, wid) in seen_at if rev in acked_at]
    return {"mode": mode, "watchers": watchers, "punches": punches, "writer_interval_s": interval,
            "window_s": round(window, 1), "watcher_requests": requests,
            "requests_per_watcher_per_minute": round(requests / watchers / (window / 60), 1),
            "delivered": f"{len(seen_at)}/{punches * watchers}",
            "freshness_ms": {"p50": pct(delays, 50), "p95": pct(delays, 95), "max": pct(delays, 100)}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--watchers", type=int, default=20)
    ap.add_argument("--punches", type=int, default=30)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--modes", default="poll-5,poll-15,sse,sse-debounce,sse-lossy")
    ap.add_argument("--out", default="notify-vs-poll.json")
    a = ap.parse_args()
    results = [asyncio.run(run(m, a.watchers, a.punches, a.interval)) for m in a.modes.split(",")]
    out = Path(__file__).parent / "results"
    (out / "notify").mkdir(parents=True, exist_ok=True)
    (out / "notify" / a.out).write_text(json.dumps(results, indent=2))
    print("| Mode | Watcher requests | Requests / watcher / min | Delivered | Freshness ms p50 / p95 / max |")
    print("|---|---|---|---|---|")
    for r in results:
        f = r["freshness_ms"]
        print(f"| {r['mode']} | {r['watcher_requests']} | {r['requests_per_watcher_per_minute']} | {r['delivered']} | {f['p50']} / {f['p95']} / {f['max']} |")


if __name__ == "__main__":
    main()
