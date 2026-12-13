"""End-to-end tests against the running Docker Compose stack (API + CDC + DynamoDB Local + PostgreSQL
+ self-hosted PowerSync). Start it first:  cd poc && ./scripts/up.sh --powersync
These talk HTTP only, exactly like a device. Latencies printed here are LOCAL EMULATOR measurements
(DynamoDB Local, polling CDC runner, single host); they are not AWS production numbers."""
from __future__ import annotations

import json
import os
import statistics
import time
import uuid
from datetime import datetime, timezone

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

API = os.getenv("API_URL", "http://127.0.0.1:18080")
PS = os.getenv("POWERSYNC_URL", "http://127.0.0.1:18090")
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "local-admin-key-not-a-secret")}


def up(url):
    try:
        return httpx.get(url, timeout=2).status_code < 500
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(not up(API + "/health"), reason="compose stack not running")
needs_powersync = pytest.mark.skipif(not up(PS + "/probes/liveness"), reason="PowerSync profile not running")


def enroll(tenant="tenant-a", location="loc-a1", kind="kiosk", employee=None):
    code = httpx.post(API + "/v1/admin/enrollment-codes", headers=ADMIN,
                      json={"tenant_id": tenant, "location_id": location, "device_kind": kind,
                            "employee_id": employee}).json()["enrollment_code"]
    return httpx.post(API + "/v1/auth/enroll", json={"enrollment_code": code, "device_label": "e2e"}).json()


def op(seq, employee="e100", punch_type="CLOCK_IN"):
    return {"op_id": str(uuid.uuid4()), "seq": seq, "type": "PUNCH",
            "payload": {"punch_id": str(uuid.uuid4()), "employee_id": employee, "punch_type": punch_type,
                        "device_time": datetime.now(timezone.utc).isoformat()}}


def push(tokens, ops, wait_ms=0):
    r = httpx.post(API + f"/v1/sync/push?wait_projection_ms={wait_ms}", json={"ops": ops},
                   headers={"Authorization": "Bearer " + tokens["access_token"]}, timeout=20)
    assert r.status_code == 200, r.text
    return r.json()["results"]


def powersync_once(token: str, buckets=None, timeout=10.0, parameters=None) -> tuple[int, list[dict], dict]:
    """One sync session: read until checkpoint_complete. Returns (status, rows, bucket positions)."""
    rows, positions = [], {}
    with httpx.stream("POST", PS + "/sync/stream", headers={"Authorization": "Token " + token},
                      json={"buckets": buckets or [], "include_checksum": True, "raw_data": True,
                            **({"parameters": parameters} if parameters else {})},
                      timeout=timeout) as r:
        if r.status_code != 200:
            r.read()
            return r.status_code, [], {}
        for line in r.iter_lines():
            if not line:
                continue
            msg = json.loads(line)
            if "data" in msg:
                d = msg["data"]
                positions[d["bucket"]] = d["data"][-1]["op_id"] if d["data"] else d.get("after", "0")
                rows += [json.loads(x["data"]) for x in d["data"] if x["op"] == "PUT"]
            if "checkpoint_complete" in msg:
                return 200, rows, positions
    return 200, rows, positions


def wait_powersync(token, punch_ids: set[str], timeout=20.0) -> float:
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        _, rows, _ = powersync_once(token)
        if punch_ids <= {r["id"] for r in rows}:
            return time.monotonic() - start
        time.sleep(0.05)
    raise AssertionError("rows not delivered by PowerSync in time")


def test_option_c_pull_path_over_http():
    t = enroll()
    res = push(t, [op(1), op(2, "e101")])
    assert [r["status"] for r in res] == ["APPLIED", "APPLIED"]
    page = httpx.get(API + "/v1/sync/pull?cursor=0&limit=500",
                     headers={"Authorization": "Bearer " + t["access_token"]}).json()
    assert {r["punch_id"] for r in res} <= {c["punch_id"] for c in page["changes"]}


@needs_powersync
def test_three_stages_are_distinct_and_measured():
    """Authoritative write -> projection -> client replication, timed separately (n=20)."""
    t = enroll()
    ack, projected, replicated = [], [], []
    for i in range(1, 21):
        o = op(i, "e100" if i % 2 else "e101", "CLOCK_IN" if i % 4 < 2 else "CLOCK_OUT")
        t0 = time.monotonic()
        r = push(t, [o])[0]
        t1 = time.monotonic()
        assert r["status"] == "APPLIED" and "projected" not in r  # ack = DynamoDB commit only
        status = httpx.post(API + "/v1/sync/push?wait_projection_ms=10000", json={"ops": [o]},
                            headers={"Authorization": "Bearer " + t["access_token"]}).json()["results"][0]
        t2 = time.monotonic()
        assert status["status"] == "DUPLICATE" and status["projected"] is True
        wait_powersync(t["access_token"], {o["payload"]["punch_id"]})
        t3 = time.monotonic()
        ack.append((t1 - t0) * 1000)
        projected.append((t2 - t0) * 1000)
        replicated.append((t3 - t0) * 1000)

    def summary(xs):
        xs = sorted(xs)
        return f"p50={statistics.median(xs):.0f}ms p95={xs[int(len(xs) * 0.95) - 1]:.0f}ms max={xs[-1]:.0f}ms"
    print(f"\nLOCAL EMULATOR, n=20 sequential punches:"
          f"\n  DynamoDB commit ack      {summary(ack)}"
          f"\n  + PostgreSQL projection  {summary(projected)}"
          f"\n  + PowerSync delivered    {summary(replicated)}")


@needs_powersync
def test_powersync_tenant_and_scope_isolation():
    a, b = enroll("tenant-a", "loc-a1"), enroll("tenant-b", "loc-b1")
    mine = enroll("tenant-a", "loc-a1", "personal", "e101")
    ra = push(a, [op(1, "e100"), op(2, "e101")])
    rb = push(b, [op(1, "e200")], wait_ms=10000)
    wait_powersync(a["access_token"], {r["punch_id"] for r in ra})
    _, rows_b, _ = powersync_once(b["access_token"])
    assert {r["tenant_id"] for r in rows_b} == {"tenant-b"}
    assert not {r["punch_id"] for r in ra} & {r["id"] for r in rows_b}
    assert rb[0]["punch_id"] in {r["id"] for r in rows_b}
    _, rows_mine, _ = powersync_once(mine["access_token"])
    assert rows_mine and {r["employee_id"] for r in rows_mine} == {"e101"}
    # A client cannot widen scope with client-supplied parameters; buckets come from the JWT only.
    status, smuggled, _ = powersync_once(b["access_token"], parameters={"tenant_id": "tenant-a",
                                                                         "location_id": "loc-a1"})
    assert status == 200 and {r["tenant_id"] for r in smuggled} == {"tenant-b"}


@needs_powersync
def test_powersync_incremental_sync_resumes_from_bucket_position():
    t = enroll("tenant-a", "loc-a2")
    first = push(t, [op(1, "e101")], wait_ms=10000)
    wait_powersync(t["access_token"], {first[0]["punch_id"]})
    _, rows, positions = powersync_once(t["access_token"])
    second = push(t, [op(2, "e101", "CLOCK_OUT")], wait_ms=10000)
    wait_powersync(t["access_token"], {second[0]["punch_id"]})
    buckets = [{"name": k, "after": v} for k, v in positions.items()]
    _, delta, _ = powersync_once(t["access_token"], buckets)
    assert [r["id"] for r in delta] == [second[0]["punch_id"]]  # only the new change


@needs_powersync
def test_powersync_rejects_forged_and_expired_tokens():
    t = enroll()
    claims = jwt.decode(t["access_token"], options={"verify_signature": False})
    kid = jwt.get_unverified_header(t["access_token"])["kid"]
    attacker = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    forged = jwt.encode({**claims, "tenant_id": "tenant-b", "location_id": "loc-b1"}, attacker,
                        algorithm="RS256", headers={"kid": kid})
    assert powersync_once(forged)[0] == 401
    expired = jwt.encode({**claims, "iat": claims["iat"] - 7200, "exp": claims["iat"] - 3600}, attacker,
                         algorithm="RS256", headers={"kid": kid})
    assert powersync_once(expired)[0] == 401


@needs_powersync
def test_revocation_gap_between_api_and_powersync():
    """Finding: the write API enforces revocation immediately; PowerSync validates only the JWT, so a
    revoked device keeps READ access until the access token expires (bounded by ACCESS_TOKEN_TTL)."""
    t = enroll()
    me = httpx.get(API + "/v1/me", headers={"Authorization": "Bearer " + t["access_token"]}).json()
    httpx.post(API + f"/v1/admin/sessions/{me['session_id']}/revoke", headers=ADMIN)
    assert httpx.get(API + "/v1/sync/pull", headers={"Authorization": "Bearer " + t["access_token"]}).status_code == 401
    assert powersync_once(t["access_token"])[0] == 200  # still accepted by PowerSync until exp
    assert httpx.post(API + "/v1/auth/refresh", json={"refresh_token": t["refresh_token"]}).status_code == 401


def test_projection_status_and_reconcile_endpoints():
    st = httpx.get(API + "/v1/admin/projection/status", headers=ADMIN, timeout=20).json()
    assert "max_rev_lag" in st and st["parked_poison_events"] >= 0
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        report = httpx.post(API + "/v1/admin/projection/reconcile", headers=ADMIN, timeout=30).json()
        if report["missing_total"] == 0:
            break
        time.sleep(0.5)
    assert report["missing_total"] == 0 and report["unexpected_total"] == 0
