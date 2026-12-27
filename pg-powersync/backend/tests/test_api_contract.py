"""Phase 1 HTTP contract: protocol negotiation for QUARANTINED results, over the real FastAPI app and PostgreSQL.

STATUS: NOT RUN. Written, not yet executed.
"""
import uuid
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from clockapi.api import create_app
from clockapi.db import Database
from clockapi.outbox import LogPublisher
from conftest import TEST_DB, needs_pg

pytestmark = needs_pg


@pytest.fixture
def client(settings, db, keys):
    app = create_app(settings, Database(TEST_DB), keys, publisher=LogPublisher())  # own pool: lifespan opens/closes it
    with TestClient(app) as c:
        yield c


def enroll(client, settings, tenant="tenant-a", location="loc-a1") -> dict:
    code = client.post("/v1/admin/enrollment-codes", headers={"X-Admin-Key": settings.admin_api_key},
                       json={"tenant_id": tenant, "location_id": location}).json()["enrollment_code"]
    return client.post("/v1/auth/enroll", json={"enrollment_code": code, "device_label": "contract"}).json()


def op(employee="nobody", capture=None):
    o = {"op_id": str(uuid.uuid4()), "seq": 1,
         "payload": {"punch_id": str(uuid.uuid4()), "employee_id": employee, "punch_type": "CLOCK_IN",
                     "device_time": datetime.now(timezone.utc).isoformat()}}
    if capture:
        o["capture"] = capture
    return o


def upload(client, tokens, ops, protocol=None):
    headers = {"Authorization": "Bearer " + tokens["access_token"], **({"X-Clock-Protocol": protocol} if protocol else {})}
    return client.post("/v1/clock/upload", json={"ops": ops}, headers=headers)


def test_protocol_2_client_gets_quarantined(client, settings):
    """Invariant: an unambiguous acknowledgement that the punch was stored for review (status + review_id)."""
    t = enroll(client, settings)
    body = upload(client, t, [op(capture={"tenant_id": "tenant-a", "location_id": "loc-a1"})], protocol="2").json()
    r = body["results"][0]
    assert body["protocol"] == 2
    assert (r["status"], r["code"], r["stored_for_review"]) == ("QUARANTINED", "EMPLOYEE_NOT_FOUND", True) and r["review_id"]


def test_protocol_1_client_sees_permanent_rejected_with_same_record(client, settings):
    """Invariant: older clients (which retry unknown statuses forever) see REJECTED (permanent, as before), with
    stored_for_review telling newer tooling the server holds it. Rendering does not change what is stored."""
    t = enroll(client, settings)
    o = op(capture={"tenant_id": "tenant-a", "location_id": "loc-a1"})   # stamped; rendering is what differs
    legacy = upload(client, t, [o]).json()["results"][0]
    assert (legacy["status"], legacy["code"], legacy["stored_for_review"]) == ("REJECTED", "EMPLOYEE_NOT_FOUND", True)
    upgraded = upload(client, t, [o], protocol="2").json()["results"][0]          # same op after a client upgrade
    assert upgraded["status"] == "QUARANTINED" and upgraded["review_id"] == legacy["review_id"] and upgraded["replayed"]


def test_capture_cannot_be_smuggled_into_payload_or_body(client, settings):
    """Invariant: scope still never comes from the body: capture is accepted only in its own validated object."""
    t = enroll(client, settings)
    smuggled = op("e100"); smuggled["payload"]["location_id"] = "loc-b1"
    assert upload(client, t, [smuggled], protocol="2").json()["results"][0]["code"] == "INVALID_OP"
    bad = op("e100", capture={"tenant_id": "tenant-a", "location_id": "loc-a1", "role": "admin"})
    assert upload(client, t, [bad], protocol="2").json()["results"][0]["code"] == "INVALID_OP"


def test_review_listing_is_tenant_scoped(client, settings):
    """Invariant: the admin review listing returns only the requested tenant's records."""
    t = enroll(client, settings)
    upload(client, t, [op()], protocol="2")
    admin = {"X-Admin-Key": settings.admin_api_key}
    assert len(client.get("/v1/admin/tenants/tenant-a/punch-reviews", headers=admin).json()["reviews"]) == 1
    assert client.get("/v1/admin/tenants/tenant-b/punch-reviews", headers=admin).json()["reviews"] == []


@pytest.mark.parametrize("header,expected", [(None, 1), ("1", 1), ("2", 2), ("9", 2), ("abc", 1), ("0", 1)])
def test_negotiated_protocol_is_echoed(client, settings, header, expected):
    """Invariant (R2): every response states the protocol its results were rendered with (min(requested, server max))
    and the server maximum, so a client can refuse acknowledgements rendered for another protocol. NOT RUN."""
    t = enroll(client, settings)
    body = upload(client, t, [op(capture={"tenant_id": "tenant-a", "location_id": "loc-a1"})], protocol=header).json()
    assert body["protocol"] == expected and body["server_protocol"] == 2
    assert body["results"][0]["status"] == ("QUARANTINED" if expected >= 2 else "REJECTED")


def test_enrollment_request_id_recovers_over_http(client, settings):
    """Invariant (R4): the HTTP contract carries enrollment_request_id; a retried request gets "replayed": true and
    the same device; a malformed id is a 422, not a silent new enrollment. NOT RUN."""
    code = client.post("/v1/admin/enrollment-codes", headers={"X-Admin-Key": settings.admin_api_key},
                       json={"tenant_id": "tenant-a", "location_id": "loc-a1"}).json()["enrollment_code"]
    body = {"enrollment_code": code, "device_label": "contract", "enrollment_request_id": str(uuid.uuid4())}
    first = client.post("/v1/auth/enroll", json=body)
    again = client.post("/v1/auth/enroll", json=body)
    assert first.status_code == 201 and again.status_code == 201
    assert again.json()["device_id"] == first.json()["device_id"] and again.json()["replayed"] is True
    assert "replayed" not in first.json()
    bad = client.post("/v1/auth/enroll", json={**body, "enrollment_request_id": "not-a-uuid"})
    assert bad.status_code == 422
