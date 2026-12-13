"""HTTP contract plus model-based fault injection with the reference client."""
import os
import random
import tempfile
import uuid
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, given, settings as hsettings, strategies as st

from punchclock.api import create_app
from reference_client import ReferenceClient, TransportError
from conftest import needs_dynamo, punch_op

pytestmark = needs_dynamo
ADMIN = {"X-Admin-Key": "local-admin-key-not-a-secret"}


@pytest.fixture
def api(settings, store, keys):
    return TestClient(create_app(settings, store, keys, projector=None))


def enroll_http(api, tenant="tenant-a", location="loc-a1", kind="kiosk", employee=None):
    code = api.post("/v1/admin/enrollment-codes", headers=ADMIN,
                    json={"tenant_id": tenant, "location_id": location, "device_kind": kind,
                          "employee_id": employee}).json()["enrollment_code"]
    r = api.post("/v1/auth/enroll", json={"enrollment_code": code, "device_label": "kiosk-1"})
    assert r.status_code == 201
    return r.json()


def bearer(tokens):
    return {"Authorization": "Bearer " + tokens["access_token"]}


def test_http_auth_failures(api):
    assert api.get("/v1/sync/pull").json() == {"code": "token_missing"}
    r = api.get("/v1/sync/pull", headers={"Authorization": "Bearer abc.def.ghi"})
    assert r.status_code == 401 and r.json()["code"] == "token_invalid"
    assert "Bearer" in r.headers["www-authenticate"]
    assert api.post("/v1/admin/enrollment-codes", json={"tenant_id": "x", "location_id": "y"}).status_code == 403
    assert api.post("/v1/auth/refresh", json={"refresh_token": "0" * 24 + ".nope"}).status_code == 401


def test_http_push_pull_refresh_revoke(api):
    t = enroll_http(api)
    me = api.get("/v1/me", headers=bearer(t)).json()
    assert me["tenant_id"] == "tenant-a" and me["location_id"] == "loc-a1"
    r = api.post("/v1/sync/push", headers=bearer(t), json={"ops": [punch_op(1)]})
    assert r.status_code == 200 and r.json()["results"][0]["status"] == "APPLIED" and r.json()["server_time"]
    # Tenant id smuggled into the envelope is refused (body never carries scope).
    r = api.post("/v1/sync/push", headers=bearer(t), json={"ops": [punch_op(2)], "tenant_id": "tenant-b"})
    assert r.status_code == 422
    assert api.post("/v1/sync/push", headers=bearer(t), json={"ops": [punch_op(i) for i in range(101)]}).status_code == 422
    refreshed = api.post("/v1/auth/refresh", json={"refresh_token": t["refresh_token"]}).json()
    assert len(api.get("/v1/sync/pull", headers=bearer(refreshed)).json()["changes"]) == 1
    api.post(f"/v1/admin/sessions/{me['session_id']}/revoke", headers=ADMIN)
    assert api.get("/v1/sync/pull", headers=bearer(refreshed)).json()["code"] == "session_revoked"


def test_http_jwks_and_health(api):
    jwks = api.get("/.well-known/jwks.json").json()
    assert jwks["keys"][0]["kty"] == "RSA" and "d" not in jwks["keys"][0]  # public only
    assert api.get("/health").json()["dynamodb"] == "ok"


def test_cross_tenant_read_attempt_via_http(api):
    a, b = enroll_http(api, "tenant-a", "loc-a1"), enroll_http(api, "tenant-b", "loc-b1")
    api.post("/v1/sync/push", headers=bearer(a), json={"ops": [punch_op(1, "e100")]})
    assert api.get("/v1/sync/pull?cursor=0", headers=bearer(b)).json()["changes"] == []
    r = api.post("/v1/sync/push", headers=bearer(b), json={"ops": [punch_op(1, "e100")]})
    assert r.json()["results"][0]["code"] == "EMPLOYEE_NOT_FOUND"


class FaultyTransport:
    """Wraps the ASGI client. Faults: request lost (no effect), response lost (effect applied),
    duplicated request, 503 from a proxy. Deterministic from a seed."""

    def __init__(self, api, tokens, rng, p_fault):
        self.api, self.tokens, self.rng, self.p = api, tokens, rng, p_fault
        self.enabled = True
        self.faults = {"request_lost": 0, "response_lost": 0, "duplicate": 0, "http_503": 0}

    def __call__(self, method, path, body):
        fault = self.rng.random() < self.p and self.enabled
        kind = self.rng.choice(list(self.faults)) if fault else None
        if kind:
            self.faults[kind] += 1
        if kind == "request_lost":
            raise TransportError("connection reset before send")
        if kind == "http_503":
            return 503, None
        send = (lambda: self.api.post(path, json=body, headers=bearer(self.tokens))) if method == "POST" \
            else (lambda: self.api.get(path, headers=bearer(self.tokens)))
        r = send()
        if kind == "duplicate":
            r = send()
        if kind == "response_lost":
            raise TransportError("timeout after server commit")
        return r.status_code, r.json()


@hsettings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(seed=st.integers(0, 2**32 - 1), n_punches=st.integers(1, 25), p_fault=st.floats(0.0, 0.6),
       restart_every=st.integers(2, 7))
def test_model_offline_punches_survive_faults_and_restarts(api, seed, n_punches, p_fault, restart_every):
    """Model-based property: for any fault schedule, once connectivity is healthy the server journal holds
    exactly the punches the employee recorded (no loss, no duplicates), the outbox drains, and the local
    database equals the authoritative feed."""
    rng = random.Random(seed)
    store = api.app.state.store
    loc = "m" + uuid.uuid4().hex[:10]  # fresh location feed per example
    store.upsert_location("tenant-a", "org-a1", loc)
    employees = [loc + "-1", loc + "-2"]
    for e in employees:
        store.upsert_employee("tenant-a", e, [loc])
    tokens = enroll_http(api, "tenant-a", loc)
    path = os.path.join(tempfile.mkdtemp(), "client.sqlite")
    client = ReferenceClient(path)
    transport = FaultyTransport(api, tokens, rng, p_fault)
    created = []
    for i in range(n_punches):
        created.append(client.punch(rng.choice(employees), rng.choice(["CLOCK_IN", "CLOCK_OUT"])))
        if i % restart_every == 0:
            client.restart()  # process death / device reboot between operations
        if rng.random() < 0.5:  # connectivity flaps: try to sync, tolerate failure
            try:
                client.push_once(transport)
                client.pull_once(transport)
            except TransportError:
                pass
        assert set(created) <= client.visible_punches()  # nothing the user recorded disappears from the UI
    if n_punches >= 30 and p_fault >= 0.5:
        assert transport.faults["response_lost"] > 0 and transport.faults["request_lost"] > 0, transport.faults
    transport.enabled = False  # network recovers
    client.restart()
    client.sync(transport)
    server = api.get("/v1/sync/pull?cursor=0&limit=500", headers=bearer(tokens)).json()["changes"]
    server_ids = [c["punch_id"] for c in server]
    assert sorted(server_ids) == sorted(created) and len(server_ids) == len(set(server_ids))
    assert [c["rev"] for c in server] == list(range(1, len(created) + 1))
    assert client.pending() == [] and client.acked() == []
    local = sorted(r[0] for r in client.db.execute("SELECT punch_id FROM punches"))
    assert local == sorted(server_ids)
    # FIFO: server device sequence follows local creation order.
    seqs = [c["rev"] for c in sorted(server, key=lambda c: created.index(c["punch_id"]))]
    assert seqs == sorted(seqs)


def test_model_fault_injection_is_effective(api):
    """Guard against a vacuous property test: a fixed heavy-fault schedule must actually inject
    lost responses and lost requests, and the invariants still hold."""
    test_model_offline_punches_survive_faults_and_restarts.hypothesis.inner_test(
        api, seed=1234, n_punches=30, p_fault=0.5, restart_every=3)


def test_at_most_once_client_would_lose_punches(api):
    """Negative control: a client that deletes an op after a timeout (assuming success) loses data
    under the same faults. This is why the outbox keeps ops until an acknowledgment is recorded."""
    store = api.app.state.store
    store.upsert_location("tenant-a", "org-a1", "neg-ctl")
    store.upsert_employee("tenant-a", "neg-1", ["neg-ctl"])
    tokens = enroll_http(api, "tenant-a", "neg-ctl")
    transport = FaultyTransport(api, tokens, random.Random(5), 1.0)
    transport.faults = {"request_lost": 0}
    client = ReferenceClient(os.path.join(tempfile.mkdtemp(), "naive.sqlite"))
    client.punch("neg-1", "CLOCK_IN")
    try:
        client.push_once(transport)
    except TransportError:
        client.db.execute("DELETE FROM outbox")  # the naive client's bug
    transport.enabled = False
    client.sync(transport)
    server = api.get("/v1/sync/pull?cursor=0", headers=bearer(tokens)).json()["changes"]
    assert server == [] and transport.faults["request_lost"] == 1
