"""Chaos tests against REAL infrastructure failures of the local stack (containers are killed,
paused and stopped). Opt-in because they disrupt the stack: `CHAOS=1 pytest -s chaos`.

Each test injects one failure, lets the client do what the production client does (retry the
same op_ids), then checks the invariants that must survive any failure:
  * no accepted punch is lost; no duplicate business effect (one revision per op, gap-free feed)
  * the projection converges after recovery (no missing rows)
Throttling, contention, notification loss and clock skew are simulated deterministically in the
unit/integration suites instead (DynamoDB Local cannot throttle).
"""
from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e"))
from test_stack_e2e import powersync_once, up  # noqa: E402

API = os.getenv("API_URL", "http://127.0.0.1:18080")
PS = os.getenv("POWERSYNC_URL", "http://127.0.0.1:18090")
CDC_METRICS = os.getenv("CDC_METRICS_URL", "http://127.0.0.1:19101/metrics")
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "local-admin-key-not-a-secret")}
POC = Path(__file__).resolve().parents[1]

pytestmark = [pytest.mark.skipif(os.getenv("CHAOS") != "1", reason="set CHAOS=1: these tests kill containers"),
              pytest.mark.skipif(not up(API), reason="stack not running")]


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", "--profile", "powersync", *args], cwd=POC, check=True, capture_output=True, timeout=180)


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=60)


def wait_until(predicate, timeout=60.0, every=0.25):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if predicate():
                return True
        except Exception:  # noqa: BLE001 - a component may still be restarting
            pass
        time.sleep(every)
    return False


def enroll(location="loc-a1"):
    code = httpx.post(API + "/v1/admin/enrollment-codes", headers=ADMIN,
                      json={"tenant_id": "tenant-a", "location_id": location}).json()["enrollment_code"]
    return httpx.post(API + "/v1/auth/enroll", json={"enrollment_code": code, "device_label": "chaos"}).json()


def ops(n, employee="e101"):
    return [{"op_id": str(uuid.uuid4()), "seq": i + 1, "type": "PUNCH",
             "payload": {"punch_id": str(uuid.uuid4()), "employee_id": employee,
                         "punch_type": "CLOCK_IN" if i % 2 == 0 else "CLOCK_OUT",
                         "device_time": datetime.now(timezone.utc).isoformat()}} for i in range(n)]


def push_until_acknowledged(tokens, batch, timeout=120.0, request_timeout=10.0) -> dict[str, dict]:
    """The production client's behaviour: re-send unacknowledged ops with the same op_ids."""
    acked: dict[str, dict] = {}
    attempts = 0
    deadline = time.time() + timeout
    while len(acked) < len(batch) and time.time() < deadline:
        pending = [o for o in batch if o["op_id"] not in acked]
        attempts += 1
        try:
            r = httpx.post(API + "/v1/sync/push", json={"ops": pending}, timeout=request_timeout,
                           headers={"Authorization": "Bearer " + tokens["access_token"]})
            if r.status_code == 200:
                for res in r.json()["results"]:
                    if res["status"] in ("APPLIED", "DUPLICATE", "REJECTED"):
                        acked.setdefault(res["op_id"], res)
        except httpx.HTTPError:
            pass  # outcome unknown: the next attempt resolves it idempotently
        time.sleep(0.3)
    assert len(acked) == len(batch), f"not all ops acknowledged after {attempts} attempts"
    return acked


def assert_exactly_once(acked: dict[str, dict], batch):
    revs = [acked[o["op_id"]]["rev"] for o in batch]
    assert len(set(revs)) == len(revs), "two ops share a revision"
    assert revs == sorted(revs), "FIFO order violated"
    assert all(r["status"] in ("APPLIED", "DUPLICATE") for r in acked.values())
    integrity = httpx.get(API + "/v1/admin/integrity", headers=ADMIN).json()
    assert integrity["feeds_with_gaps"] == 0, integrity


def feed_lag(location: str) -> int:
    status = httpx.get(API + "/v1/admin/projection/status", headers=ADMIN, timeout=10).json()
    return next(f["rev_lag"] for f in status["feeds"] if f["tenant_id"] == "tenant-a" and f["location_id"] == location)


def test_api_process_killed_mid_batch_then_retried():
    """SIGKILL the API while it is committing a 100-op batch: some ops are committed, the client
    never sees an answer. Re-sending the same op_ids after restart yields one effect per op."""
    tokens = enroll()
    batch = ops(100)  # the maximum batch: long enough that the kill (a few hundred ms) lands mid-batch
    t = threading.Thread(target=lambda: httpx.post(API + "/v1/sync/push", json={"ops": batch}, timeout=30,
                                                   headers={"Authorization": "Bearer " + tokens["access_token"]}))
    t.start()
    # Kill as soon as part of the batch is committed (device last_seq on the server), not on a timer.
    device = f"{API}/v1/admin/tenants/tenant-a/devices/{tokens['device_id']}"
    assert wait_until(lambda: httpx.get(device, headers=ADMIN, timeout=2).json()["last_seq"] >= 3, 30, every=0.01)
    docker("kill", "punchclock-poc-api-1")
    t.join(35)
    compose("up", "-d", "--wait", "api")
    acked = push_until_acknowledged(tokens, batch)
    assert_exactly_once(acked, batch)
    statuses = [r["status"] for r in acked.values()]
    assert 3 <= statuses.count("DUPLICATE") < len(batch), "the kill must land mid-batch"
    print(f"\n  killed mid-batch: {statuses.count('DUPLICATE')} ops had been committed before the kill, "
          f"{statuses.count('APPLIED')} were committed on retry")


def test_dynamodb_frozen_requests_time_out_then_resolve_idempotently():
    """Freeze DynamoDB (docker pause keeps its in-memory data). Client requests time out with an
    unknown outcome; after unfreezing, the same op_ids resolve to exactly one effect each."""
    tokens = enroll()
    batch = ops(5)
    docker("pause", "punchclock-poc-dynamodb-1")
    try:
        with pytest.raises(httpx.TimeoutException):
            httpx.post(API + "/v1/sync/push", json={"ops": batch}, timeout=3,
                       headers={"Authorization": "Bearer " + tokens["access_token"]})
    finally:
        docker("unpause", "punchclock-poc-dynamodb-1")
    acked = push_until_acknowledged(tokens, batch, request_timeout=40)
    assert_exactly_once(acked, batch)


def test_postgres_outage_does_not_block_writes_and_projection_converges():
    tokens = enroll("loc-a2")
    compose("stop", "postgres")
    try:
        batch = ops(5)
        acked = push_until_acknowledged(tokens, batch, timeout=30)  # Option C write path does not need PostgreSQL
        assert all(r["status"] == "APPLIED" for r in acked.values())
        health = httpx.get(API + "/health").json()
        assert health == {"dynamodb": "ok", "projection": "unavailable"}
        assert wait_until(lambda: "punch_cdc_poll_failures_total 0.0" not in httpx.get(CDC_METRICS).text, 30)
    finally:
        compose("start", "postgres")
    assert wait_until(lambda: feed_lag("loc-a2") == 0, 120), "projection did not catch up after PostgreSQL returned"
    report = httpx.post(API + "/v1/admin/projection/reconcile", headers=ADMIN, timeout=60).json()
    assert report["missing_total"] == 0 and report["conflicting_total"] == 0, report


def test_cdc_interruption_builds_lag_then_recovers_from_checkpoint():
    tokens = enroll()
    compose("stop", "cdc")
    try:
        before = feed_lag("loc-a1")
        push_until_acknowledged(tokens, ops(6))
        assert feed_lag("loc-a1") == before + 6, "lag must be visible while the projector is down"
    finally:
        compose("start", "cdc")
    assert wait_until(lambda: feed_lag("loc-a1") == 0, 120)


@pytest.mark.skipif(not up(PS + "/probes/liveness"), reason="PowerSync profile not running")
def test_powersync_interruption_resumes_delivery():
    tokens = enroll()
    compose("stop", "powersync")
    try:
        acked = push_until_acknowledged(tokens, ops(2))
        assert wait_until(lambda: feed_lag("loc-a1") == 0, 60)  # write + projection unaffected
    finally:
        compose("up", "-d", "--wait", "powersync")
    wanted = {r["punch_id"] for r in acked.values()}

    def delivered():
        _, rows, _ = powersync_once(tokens["access_token"], timeout=10)
        return wanted <= {row.get("id") for row in rows}
    assert wait_until(delivered, 90), "PowerSync did not deliver rows written while it was down"
