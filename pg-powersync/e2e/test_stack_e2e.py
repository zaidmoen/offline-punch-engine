"""End-to-end tests against the running Docker Compose stack (PostgreSQL + API + self-hosted PowerSync).
They speak HTTP exactly like a device (PowerSync's /sync/stream protocol and our API) and they really stop and start
containers for the outage tests. Start the stack first:  .\\scripts\\up.ps1
The SDK-level behaviour (queue, retries, checkpoints) is covered by the Kotlin scenarios (scripts/kotlin.ps1)."""
from __future__ import annotations

import json
import os
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

ROOT = Path(__file__).resolve().parent.parent
API, PS = "http://127.0.0.1:18081", "http://127.0.0.1:18091"
ADMIN = {"X-Admin-Key": "local-admin-key-not-a-secret"}


def up(url):
    try:
        return httpx.get(url, timeout=2).status_code < 500
    except httpx.HTTPError:
        return False


# REQUIRE_STACK=1 (verification runs): a missing stack fails instead of skipping every test.
if os.getenv("REQUIRE_STACK") == "1" and not (up(API + "/health") and up(PS + "/probes/liveness")):
    raise RuntimeError("REQUIRE_STACK=1 but the compose stack (API + PowerSync) is not reachable")
pytestmark = pytest.mark.skipif(not (up(API + "/health") and up(PS + "/probes/liveness")), reason="stack not running")


def compose(*args):
    subprocess.run(["docker", "compose", "-f", str(ROOT / "compose.yaml"), *args], check=True, capture_output=True)


def enroll(tenant="tenant-a", location="loc-a1"):
    code = httpx.post(API + "/v1/admin/enrollment-codes", headers=ADMIN,
                      json={"tenant_id": tenant, "location_id": location}).json()["enrollment_code"]
    return httpx.post(API + "/v1/auth/enroll", json={"enrollment_code": code, "device_label": "e2e"}).json()


def employee(brand="loc-a1") -> str:
    emp = "x" + uuid.uuid4().hex[:10]
    r = httpx.post(API + "/v1/internal/offline-clock-sync", headers=ADMIN, json={"message_id": "e2e-" + emp, "body": {
        "code": "EMPLOYEE-UPSERT", "data": {"user_id": "u" + emp, "employee_id": emp, "entries": [{"brand_id": brand}]}}})
    assert r.json() == {"result": "APPLIED"}, r.text
    return emp


def op(seq, emp, kind="CLOCK_IN"):
    return {"op_id": str(uuid.uuid4()), "seq": seq, "payload": {"punch_id": str(uuid.uuid4()), "employee_id": emp,
                                                                "punch_type": kind,
                                                                "device_time": datetime.now(timezone.utc).isoformat()}}


def stamp(tokens, ops):
    """Stamp each op with the capture scope of the token it is sent with, as a protocol-2 client does at punch time.
    Since Phase 1.1 the stack quarantines legacy (unstamped) ops by default. Ops that already carry `capture` are
    left unchanged; stamping is deterministic, so a retried batch keeps its request hash."""
    try:
        claims = jwt.decode(tokens["access_token"], options={"verify_signature": False})
    except jwt.PyJWTError:          # deliberately malformed token in an auth test: send as is
        return ops
    scope = {"tenant_id": claims["tenant_id"], "location_id": claims["location_id"]}
    return [o if "capture" in o or not isinstance(o.get("payload"), dict) else {**o, "capture": scope} for o in ops]


def upload(tokens, ops, fault=None, timeout=20, legacy=False):
    headers = {"Authorization": "Bearer " + tokens["access_token"], **({"X-Debug-Fault": fault} if fault else {})}
    body = {"ops": ops if legacy else stamp(tokens, ops)}
    return httpx.post(API + "/v1/clock/upload", json=body, headers=headers, timeout=timeout)


def stream_once(token: str, buckets=None, timeout=15.0, parameters=None):
    """One PowerSync sync session until checkpoint_complete. Returns (status, [(table, row)], bucket positions)."""
    rows, positions = [], {}
    body = {"buckets": buckets or [], "include_checksum": True, "raw_data": True, **({"parameters": parameters} if parameters else {})}
    with httpx.stream("POST", PS + "/sync/stream", headers={"Authorization": "Token " + token}, json=body, timeout=timeout) as r:
        if r.status_code != 200:
            r.read()
            return r.status_code, [], {}
        for line in r.iter_lines():
            if not line:
                continue
            msg = json.loads(line)
            if "data" in msg:
                d = msg["data"]
                positions[d["bucket"]] = d["next_after"] if "next_after" in d else d["data"][-1]["op_id"]
                rows += [(x["object_type"], json.loads(x["data"])) for x in d["data"] if x["op"] == "PUT"]
            if "checkpoint_complete" in msg:
                break
    return 200, rows, positions


def wait_stream(token, punch_ids: set[str], timeout=30.0):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        try:
            _, rows, _ = stream_once(token)
            if punch_ids <= {r["id"] for t, r in rows if t == "punches"}:
                return time.monotonic() - start
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise AssertionError("rows not delivered by PowerSync in time")


def signing_key():
    newest = sorted((ROOT / ".local" / "keys").glob("*.pem"))[-1]
    return serialization.load_pem_private_key(newest.read_bytes(), password=None)


# ---------------------------------------------------------------------------------------------------- isolation
def test_stream_scope_is_tenant_and_location_from_jwt_only():
    tokens = {loc: enroll(t, loc) for t, loc in (("tenant-a", "loc-a1"), ("tenant-a", "loc-a2"), ("tenant-b", "loc-b1"))}
    for loc, t in tokens.items():
        status, rows, _ = stream_once(t["access_token"])
        assert status == 200 and rows
        for table, row in rows:
            assert (row.get("location_id") or row["id"]) == loc, (loc, table, row)
    # Client-supplied parameters cannot widen scope: streams use auth.parameter() only.
    status, rows, _ = stream_once(tokens["loc-b1"]["access_token"], parameters={"tenant_id": "tenant-a", "location_id": "loc-a1"})
    assert status == 200 and {r["tenant_id"] for _, r in rows} == {"tenant-b"}


def test_forged_expired_and_wrong_audience_tokens_rejected_by_powersync_and_api():
    t = enroll()
    claims = jwt.decode(t["access_token"], options={"verify_signature": False})
    kid = jwt.get_unverified_header(t["access_token"])["kid"]
    attacker = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    real = signing_key()
    forged = jwt.encode({**claims, "tenant_id": "tenant-b", "location_id": "loc-b1"}, attacker, "RS256", headers={"kid": kid})
    expired = jwt.encode({**claims, "iat": claims["iat"] - 7200, "nbf": claims["iat"] - 7200, "exp": claims["iat"] - 3600},
                         real, "RS256", headers={"kid": kid})
    wrong_aud = jwt.encode({**claims, "aud": "some-other-service"}, real, "RS256", headers={"kid": kid})
    for bad in (forged, expired, wrong_aud):
        assert stream_once(bad)[0] == 401
        assert upload({"access_token": bad}, [op(1, "e100")]).status_code == 401


def test_cross_tenant_writes_are_refused():
    t = enroll("tenant-a", "loc-a1")
    r = httpx.post(API + "/v1/clock/upload", headers={"Authorization": "Bearer " + t["access_token"]},
                   json={"ops": [op(1, "e100")], "tenant_id": "tenant-b"})
    assert r.status_code == 422  # body cannot carry scope
    smuggled = op(1, "e100"); smuggled["payload"]["location_id"] = "loc-b1"
    res = upload(t, [smuggled, op(2, "e200")]).json()["results"]  # field not allowed; other tenant's employee
    assert [x["code"] for x in res] == ["INVALID_OP", "EMPLOYEE_NOT_FOUND"]


def test_revoked_device_api_immediately_powersync_until_token_expiry():
    t = enroll()
    me = httpx.get(API + "/v1/me", headers={"Authorization": "Bearer " + t["access_token"]}).json()
    httpx.post(API + f"/v1/admin/tenants/tenant-a/devices/{me['device_id']}/revoke", headers=ADMIN).raise_for_status()
    assert upload(t, [op(1, "e100")]).status_code == 401
    assert httpx.post(API + "/v1/auth/refresh", json={"refresh_token": t["refresh_token"]}).status_code == 401
    assert stream_once(t["access_token"])[0] == 200  # documented gap: bounded by ACCESS_TOKEN_TTL_SECONDS


# ---------------------------------------------------------------------------------------------------- write path
def test_lost_response_and_duplicate_delivery_over_http():
    t = enroll()
    batch = [op(1, employee()), op(2, employee())]
    lost = upload(t, batch, fault="after-commit")
    assert lost.status_code == 503  # client sees a failure ...
    retry = upload(t, batch).json()["results"]
    assert [r["status"] for r in retry] == ["DUPLICATE", "DUPLICATE"]  # ... but the commit happened exactly once
    with ThreadPoolExecutor(10) as pool:
        statuses = [r.json()["results"][0]["status"] for r in pool.map(lambda _: upload(t, batch[:1]), range(10))]
    assert set(statuses) == {"DUPLICATE"}
    ids = ",".join(o["payload"]["punch_id"] for o in batch)
    assert len(httpx.get(API + f"/v1/admin/tenants/tenant-a/punches?ids={ids}", headers=ADMIN).json()["punches"]) == 2


def test_concurrent_first_delivery_has_exactly_one_effect():
    t = enroll()
    o = op(1, employee())
    with ThreadPoolExecutor(10) as pool:
        statuses = sorted(r.json()["results"][0]["status"] for r in pool.map(lambda _: upload(t, [o]), range(10)))
    assert statuses == ["ACCEPTED"] + ["DUPLICATE"] * 9


def test_incremental_sync_after_reconnect_sends_only_changes():
    t = enroll("tenant-a", "loc-a2")
    first = upload(t, [op(1, employee("loc-a2"))]).json()["results"][0]["punch_id"]
    wait_stream(t["access_token"], {first})
    _, rows, positions = stream_once(t["access_token"])
    second = upload(t, [op(2, employee("loc-a2"))]).json()["results"][0]["punch_id"]
    wait_stream(t["access_token"], {second})
    _, delta, _ = stream_once(t["access_token"], [{"name": k, "after": v} for k, v in positions.items()])
    ids = {r["id"] for tb, r in delta if tb == "punches"}
    assert ids == {second} and len(delta) < len(rows)


def test_outbox_messages_are_relayed_after_commit():
    t = enroll()
    res = upload(t, [op(1, employee())]).json()["results"][0]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        msgs = httpx.get(API + "/v1/admin/outbox?limit=200", headers=ADMIN).json()["messages"]
        mine = [m for m in msgs if m["payload"]["data"].get("clock_id") == res["actual_clock_id"]]
        if mine and all(m["published_at"] for m in mine):
            break
        time.sleep(0.3)
    assert mine and mine[0]["message_code"] == "ACTUAL-CLOCK-APP-SYNC-LAMBDA-001" and mine[0]["published_at"]


def test_inbound_offline_clock_sync_reaches_only_that_locations_devices():
    a1, a2 = enroll("tenant-a", "loc-a1"), enroll("tenant-a", "loc-a2")
    shift = "e2e-" + uuid.uuid4().hex[:8]
    httpx.post(API + "/v1/internal/offline-clock-sync", headers=ADMIN, json={"message_id": shift, "body": {
        "code": "FORECAST-CLOCK-UPSERT", "data": {"brand_id": "loc-a2", "employee_id": "e103", "shift_id": shift,
                                                  "scheduled_start": "2026-12-20T09:00:00+00:00",
                                                  "scheduled_end": "2026-12-20T17:00:00+00:00", "version": 1}}}).raise_for_status()
    deadline, seen = time.monotonic() + 20, False
    while time.monotonic() < deadline and not seen:
        seen = any(t == "forecast_clocks" and r["shift_id"] == shift for t, r in stream_once(a2["access_token"])[1])
        time.sleep(0.3)
    assert seen
    assert not any(t == "forecast_clocks" and r["shift_id"] == shift for t, r in stream_once(a1["access_token"])[1])


# ---------------------------------------------------------------------------------------------------- Phase 1 (NOT RUN)
def test_quarantined_punch_is_stored_server_side_and_never_streamed():
    """Invariant (C1): a punch for an unknown employee is preserved on the server (review queue) and nothing of it
    reaches devices through PowerSync: neither a punches row nor any review record. NOT RUN."""
    t = enroll()
    o = op(1, "nobody-" + uuid.uuid4().hex[:6])
    o["capture"] = {"tenant_id": "tenant-a", "location_id": "loc-a1"}
    r = httpx.post(API + "/v1/clock/upload", json={"ops": [o]}, timeout=20,
                   headers={"Authorization": "Bearer " + t["access_token"], "X-Clock-Protocol": "2"}).json()["results"][0]
    assert r["status"] == "QUARANTINED" and r["review_id"]
    reviews = httpx.get(API + "/v1/admin/tenants/tenant-a/punch-reviews?limit=500", headers=ADMIN).json()["reviews"]
    assert any(x["op_id"] == o["op_id"] for x in reviews)
    time.sleep(2)  # give replication time to (wrongly) deliver anything
    _, rows, _ = stream_once(t["access_token"])
    assert not any(table == "punch_review_queue" for table, _ in rows)
    assert not any(table == "punches" and row["id"] == o["payload"]["punch_id"] for table, row in rows)


def test_legacy_op_is_quarantined_by_the_stack_default():
    """Invariant (R5): the running stack uses LEGACY_CAPTURE_POLICY=quarantine; an unstamped op is preserved, not
    applied. NOT RUN."""
    t = enroll()
    o = op(1, employee())
    r = upload(t, [o], legacy=True).json()["results"][0]
    assert (r["status"], r["code"], r["stored_for_review"]) == ("REJECTED", "CAPTURE_SCOPE_UNKNOWN", True)  # protocol 1


# ---------------------------------------------------------------------------------------------------- outages (last)
def test_postgresql_outage_then_recovery():
    t = enroll()
    batch = [op(1, employee())]
    compose("stop", "postgres")
    try:
        assert httpx.get(API + "/health", timeout=10).status_code == 503
        r = upload(t, batch)
        assert r.status_code in (401, 503)  # 401 only if the token check itself could not reach the database
        try:  # recorded, not asserted: what PowerSync does for clients while its source database is down
            ps_status = stream_once(t["access_token"], timeout=8)[0]
        except httpx.HTTPError as exc:
            ps_status = type(exc).__name__
        print(f"\n  PowerSync /sync/stream while PostgreSQL is down -> {ps_status}")
    finally:
        compose("start", "postgres")
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and not up(API + "/health"):
        time.sleep(1)
    res = upload(t, batch).json()["results"][0]
    assert res["status"] == "ACCEPTED"  # nothing had been committed during the outage
    took = wait_stream(t["access_token"], {res["punch_id"]}, timeout=90)
    print(f"\n  PostgreSQL outage: upload refused while down; accepted after restart; PowerSync delivered {took:.1f}s later")


def test_powersync_outage_writes_continue_and_stream_catches_up():
    t = enroll()
    compose("stop", "powersync")
    try:
        assert not up(PS + "/probes/liveness")
        res = upload(t, [op(1, employee())]).json()["results"][0]
        assert res["status"] == "ACCEPTED"  # write path does not depend on PowerSync
    finally:
        compose("start", "powersync")
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline and not up(PS + "/probes/liveness"):
        time.sleep(1)
    took = wait_stream(t["access_token"], {res["punch_id"]}, timeout=90)
    print(f"\n  PowerSync outage: write accepted while down; delivered {took:.1f}s after the service was back")
