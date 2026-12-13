"""Phase II behaviour against DynamoDB Local: classification, observability, diagnostics, limits,
reconciliation and Server-Sent Events over a real uvicorn server."""
import socket
import threading
import time
from dataclasses import replace

import httpx
import pytest
import uvicorn
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from conftest import needs_dynamo, needs_pg, punch_op
from punchclock.api import create_app
from punchclock.reconcile import reconcile
from punchclock.store import Store, enc, feed_pk, rev_key

pytestmark = needs_dynamo
ADMIN = {"X-Admin-Key": "local-admin-key-not-a-secret"}


def enroll_http(client, tenant="tenant-a", location="loc-a1", kind="kiosk", employee=None):
    code = client.post("/v1/admin/enrollment-codes", headers=ADMIN,
                       json={"tenant_id": tenant, "location_id": location, "device_kind": kind,
                             "employee_id": employee}).json()["enrollment_code"]
    return client.post("/v1/auth/enroll", json={"enrollment_code": code, "device_label": "k"}).json()


def bearer(tokens):
    return {"Authorization": "Bearer " + tokens["access_token"]}


@pytest.fixture
def api(settings, store, keys):
    return TestClient(create_app(settings, store, keys, projector=None))


# ------------------------------------------------------------------------------- failure classification
def test_throttling_mid_batch_keeps_earlier_acks_and_preserves_fifo(store, enroll):
    _, _, ident = enroll()
    calls = {"n": 0}

    def throttle_second(items):
        calls["n"] += 1
        if calls["n"] == 2:
            raise ClientError({"Error": {"Code": "ProvisionedThroughputExceededException", "Message": "x"}},
                              "TransactWriteItems")
    store.before_transact = throttle_second
    ops = [punch_op(1), punch_op(2), punch_op(3)]
    results = store.push(ident, ops)
    assert [r["status"] for r in results] == ["APPLIED", "RETRY", "NOT_ATTEMPTED"]
    assert results[1]["code"] == "BACKEND_UNAVAILABLE" and results[1]["retry_after_seconds"] == 1
    store.before_transact = None
    again = store.push(ident, ops)  # client resends the same batch
    assert [r["status"] for r in again] == ["DUPLICATE", "APPLIED", "APPLIED"]
    assert [r["rev"] for r in again] == [1, 2, 3]


def test_batched_and_sequential_reads_are_equivalent(settings, store, enroll):
    """BATCH_READS is a performance switch only: both paths give identical results on one table."""
    _, _, ident = enroll()
    sequential = Store(settings, batch_reads=False)
    ops = [punch_op(i, "e100" if i % 2 else "e101") for i in range(1, 7)]
    bad = punch_op(7, "e200")  # other tenant's employee
    first = [sequential.push(ident, [o])[0] if i % 2 else store.push(ident, [o])[0] for i, o in enumerate(ops)]
    assert [r["status"] for r in first] == ["APPLIED"] * 6 and [r["rev"] for r in first] == [1, 2, 3, 4, 5, 6]
    replay_a, replay_b = store.push(ident, ops), sequential.push(ident, ops)
    assert [r["rev"] for r in replay_a] == [r["rev"] for r in replay_b] == [1, 2, 3, 4, 5, 6]
    assert {r["status"] for r in replay_a + replay_b} == {"DUPLICATE"}
    assert store.push(ident, [bad])[0]["code"] == sequential.push(ident, [bad])[0]["code"] == "EMPLOYEE_NOT_FOUND"


def test_unreachable_store_on_pull_returns_503_with_retry_after(api, store):
    t = enroll_http(api)
    original = store._query_feed

    def down(*a, **k):
        raise ClientError({"Error": {"Code": "InternalServerError", "Message": "x"}}, "Query")
    store._query_feed = down
    r = api.get("/v1/sync/pull", headers=bearer(t))
    assert r.status_code == 503 and r.json()["code"] == "backend_unavailable" and r.headers["retry-after"]
    store._query_feed = original
    assert api.get("/v1/sync/pull", headers=bearer(t)).status_code == 200
    assert 'punch_backend_errors_total{kind="unavailable"} 1.0' in api.get("/metrics").text


# ------------------------------------------------------------------------------- tracing, metrics, diagnostics
def test_trace_context_flows_from_client_to_op_record_and_diagnostics(api):
    t = enroll_http(api)
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    op = punch_op(1)
    r = api.post("/v1/sync/push", headers={**bearer(t), "traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"},
                 json={"ops": [op]})
    assert r.headers["traceparent"].startswith(f"00-{trace_id}-")
    first = r.json()["results"][0]
    assert first["status"] == "APPLIED", f"first attempt did not commit (trace stored is the committing one): {first}"
    # A retry with a different trace still resolves to the original op record and its first trace.
    api.post("/v1/sync/push", headers=bearer(t), json={"ops": [op]})
    diag = api.get(f"/v1/admin/tenants/tenant-a/ops/{op['op_id']}", headers=ADMIN).json()
    assert diag["stage"] == "COMMITTED" and diag["trace_id"] == trace_id and diag["journal_present"]
    assert diag["rev"] == 1 and "employee_id" not in diag
    unknown = api.get("/v1/admin/tenants/tenant-a/ops/00000000-0000-0000-0000-000000000000", headers=ADMIN)
    assert unknown.json()["stage"] == "NOT_RECEIVED"
    device = api.get(f"/v1/admin/tenants/tenant-a/devices/{t['device_id']}", headers=ADMIN).json()
    assert device["last_seq"] == 1 and device["status"] == "active"
    metrics = api.get("/metrics").text
    assert 'punch_ops_total{code="",status="APPLIED"} 1.0' in metrics
    assert 'punch_ops_total{code="",status="DUPLICATE"} 1.0' in metrics
    for label in ("op_id", "employee_id", "punch_id", "device_id"):
        assert label + "=" not in metrics  # no high-cardinality labels


def test_op_diagnostics_degrade_when_the_projection_is_unavailable(settings, store, keys):
    """Regression: on a fresh stack the projection schema may not exist yet; diagnosing an op must still work."""
    client = TestClient(create_app(replace(settings, projection_dsn="postgresql://nobody:x@127.0.0.1:1/none"), store, keys))
    t = enroll_http(client)
    op = punch_op(1)
    client.post("/v1/sync/push", headers=bearer(t), json={"ops": [op]})
    diag = client.get(f"/v1/admin/tenants/tenant-a/ops/{op['op_id']}", headers=ADMIN).json()
    assert diag["stage"] == "COMMITTED" and diag["projected"] is None and diag["projection"] == "unavailable"


def test_metrics_endpoint_can_require_a_token(settings, store, keys):
    client = TestClient(create_app(replace(settings, metrics_token="m-local"), store, keys, projector=None))
    assert client.get("/metrics").status_code == 403
    assert client.get("/metrics", headers={"Authorization": "Bearer m-local"}).status_code == 200


def test_journal_integrity_detects_a_revision_gap(api, store):
    t = enroll_http(api)
    api.post("/v1/sync/push", headers=bearer(t), json={"ops": [punch_op(i) for i in (1, 2, 3)]})
    assert api.get("/v1/admin/integrity", headers=ADMIN).json()["feeds_with_gaps"] == 0
    store.db.delete_item(TableName=store.s.table, Key=enc({"pk": feed_pk("tenant-a", "loc-a1"), "sk": rev_key(2)}))
    report = api.get("/v1/admin/integrity", headers=ADMIN).json()
    assert report["feeds_with_gaps"] == 1 and report["feeds"][0]["missing_revs"] == [2]


# ------------------------------------------------------------------------------- request limits
def test_rate_limit_body_size_and_chunked_bodies(settings, store, keys):
    tight = replace(settings, push_rate_per_second=1, push_burst=2, max_body_bytes=4096)
    client = TestClient(create_app(tight, store, keys, projector=None))
    t = enroll_http(client)
    codes = [client.post("/v1/sync/push", headers=bearer(t), json={"ops": []}).status_code for _ in range(3)]
    assert codes == [200, 200, 429]
    limited = client.post("/v1/sync/push", headers=bearer(t), json={"ops": []})
    assert int(limited.headers["retry-after"]) >= 1
    other = enroll_http(client)  # another device keeps its own budget
    assert client.post("/v1/sync/push", headers=bearer(other), json={"ops": []}).status_code == 200
    big = {"ops": [punch_op(i) for i in range(1, 40)]}
    assert client.post("/v1/sync/push", headers=bearer(other), json=big).status_code == 413

    def chunks():
        yield b'{"ops": []}'
    r = client.post("/v1/sync/push", headers=bearer(other), content=chunks())
    assert r.status_code == 411
    assert 'punch_rate_limited_total{route="push"}' in client.get("/metrics").text


# ------------------------------------------------------------------------------- reconciliation
@needs_pg
def test_reconcile_detects_conflicting_rows_after_authoritative_reset(store, enroll, projector):
    """Regression for a real incident in this POC: DynamoDB Local (in-memory) restarted while the
    PostgreSQL volume survived. Revision numbers matched but pointed at different punches."""
    _, _, ident = enroll()
    store.push(ident, [punch_op(1), punch_op(2)])
    items = [store.journal_item("tenant-a", "loc-a1", r) for r in (1, 2)]
    projector.project_items(items)
    assert reconcile(store, projector)["conflicting_total"] == 0
    with projector.connect() as conn:  # simulate the stale projection: rev 2 points elsewhere, rev 3 extra
        conn.execute("UPDATE punches SET id='stale-punch' WHERE tenant_id='tenant-a' AND rev=2")
        conn.execute("INSERT INTO punches(id, tenant_id, org_id, location_id, rev, op_id, employee_id, device_id, "
                     "punch_type, device_time, effective_time, server_time, flags, schema_version) "
                     "SELECT 'stale-3', tenant_id, org_id, location_id, 3, op_id, employee_id, device_id, punch_type, "
                     "device_time, effective_time, server_time, flags, schema_version "
                     "FROM punches WHERE tenant_id='tenant-a' AND rev=1")
    report = reconcile(store, projector, repair=True)
    assert report["conflicting_total"] == 1 and report["unexpected_total"] == 1
    assert report["repaired"] == 0 and report["action"] == "rebuild projection: truncate + backfill"


# ------------------------------------------------------------------------------- Server-Sent Events
def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def live(settings, store, keys):
    fast = replace(settings, sse_heartbeat_seconds=0.3)
    app = create_app(fast, store, keys, projector=None)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while not server.started and time.time() < deadline:
        time.sleep(0.05)
    yield f"http://127.0.0.1:{port}", app
    server.should_exit = True
    thread.join(5)


class Events:
    """Reads one SSE stream on a background thread so tests can assert on what arrived."""

    def __init__(self, url, headers):
        self.events, self.status, self.done = [], None, threading.Event()
        self._client = httpx.Client(timeout=httpx.Timeout(10, read=10))
        self._thread = threading.Thread(target=self._run, args=(url, headers), daemon=True)
        self._thread.start()

    def _run(self, url, headers):
        try:
            with self._client.stream("GET", url, headers=headers) as r:
                self.status = r.status_code
                event, data = None, None
                for line in r.iter_lines():
                    if line.startswith("event: "):
                        event = line[7:]
                    elif line.startswith("data: "):
                        data = line[6:]
                    elif line == "" and event:
                        self.events.append((event, data))
                        event, data = None, None
        except httpx.HTTPError:
            pass
        finally:
            self.done.set()

    def wait_for(self, predicate, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate(self.events):
                return True
            time.sleep(0.02)
        return False

    def close(self):
        self._client.close()


def test_sse_notifies_scoped_subscribers_and_coalesces(live):
    base, _ = live
    with httpx.Client(base_url=base) as c:
        writer, watcher, other_tenant = enroll_http(c), enroll_http(c), enroll_http(c, "tenant-b", "loc-b1")
        c.post("/v1/sync/push", headers=bearer(writer), json={"ops": [punch_op(1)]})
        a = Events(base + "/v1/sync/events", bearer(watcher))
        b = Events(base + "/v1/sync/events", bearer(other_tenant))
        assert a.wait_for(lambda ev: ("hello", '{"rev":1}') in ev)  # head on connect: missed-update recovery
        assert b.wait_for(lambda ev: ("hello", '{"rev":0}') in ev)
        c.post("/v1/sync/push", headers=bearer(writer), json={"ops": [punch_op(i) for i in range(2, 12)]})
        assert a.wait_for(lambda ev: ("changed", '{"rev":11}') in ev)
        time.sleep(0.5)
        assert not [e for e in b.events if e[0] == "changed"]  # tenant-b never hears about tenant-a
        assert len([e for e in a.events if e[0] == "changed"]) == 1  # one batch, one notification
        assert c.get("/metrics").text.count("punch_sse_subscribers 2.0") == 1
        a.close()
        b.close()


def test_sse_requires_a_header_token_and_ends_on_revocation(live):
    base, _ = live
    with httpx.Client(base_url=base) as c:
        t = enroll_http(c)
        assert c.get("/v1/sync/events").status_code == 401
        assert c.get("/v1/sync/events?access_token=" + t["access_token"]).status_code == 401  # never via URL
        assert c.get("/v1/sync/events", headers={"Authorization": "Bearer forged.token.value"}).status_code == 401
        stream = Events(base + "/v1/sync/events", bearer(t))
        assert stream.wait_for(lambda ev: any(e[0] == "hello" for e in ev))
        c.post(f"/v1/admin/tenants/tenant-a/devices/{t['device_id']}/revoke", headers=ADMIN)
        assert stream.wait_for(lambda ev: ("closed", '{"code":"device_revoked"}') in ev)
        assert stream.done.wait(3)
        session = enroll_http(c)
        s2 = Events(base + "/v1/sync/events", bearer(session))
        assert s2.wait_for(lambda ev: any(e[0] == "hello" for e in ev))
        sid = c.get("/v1/me", headers=bearer(session)).json()["session_id"]
        c.post(f"/v1/admin/sessions/{sid}/revoke", headers=ADMIN)
        assert s2.wait_for(lambda ev: ("reauth", '{"code":"session_revoked"}') in ev)  # next heartbeat
        stream.close()
        s2.close()
