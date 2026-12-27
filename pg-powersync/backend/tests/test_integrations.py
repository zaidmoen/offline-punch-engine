"""Existing AWS integrations kept: outbox -> SNS -> SQS ("Lpm Updates"), and Offline Clocks Sync SQS -> PostgreSQL.
SNS/SQS are emulated in-process with moto (no AWS account, no extra container). This verifies our boto3 calls and
message shapes, NOT the real AWS topics, IAM policies or the downstream LPM consumers."""
import json
from datetime import datetime, timedelta, timezone

import boto3
import pytest
from moto import mock_aws

from clockapi.inbound import apply_message, consume_sqs
from clockapi.outbox import LogPublisher, SnsPublisher, relay_once
from conftest import device, needs_pg, punch, rows

pytestmark = needs_pg


@pytest.fixture
def settings(settings):
    """This suite predates capture metadata and sends protocol-1 (legacy) ops to exercise clock logic, so it runs
    with the explicit rollout opt-in LEGACY_CAPTURE_POLICY=stable_device on history-complete devices. The default
    (quarantine) and protocol-2 ops are covered in test_punch_preservation.py (R5)."""
    from dataclasses import replace
    return replace(settings, legacy_capture_policy="stable_device")


@pytest.fixture
def aws(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        yield


def test_outbox_relay_publishes_to_existing_topics_and_lpm_updates_queue(clocks, db, aws):
    sns, sqs = boto3.client("sns"), boto3.client("sqs")
    arns = {t: sns.create_topic(Name=t)["TopicArn"]
            for t in ("actual-clock-app-sync-lambda-notification", "actual-clock-conflict-notification")}
    q = sqs.create_queue(QueueName="lpm-updates")["QueueUrl"]
    qarn = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    for arn in arns.values():
        sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=qarn, Attributes={"RawMessageDelivery": "true"})

    me = device(db)
    now = datetime.now(timezone.utc)
    clocks.apply_batch(me, [punch(1, at=now), punch(2, at=now + timedelta(seconds=20))])  # creates an auto-resolved conflict
    # clock created (1 app-sync message) + second punch superseded with an auto-resolved conflict (1 conflict message)
    assert relay_once(db, SnsPublisher(arns, client=sns)) == 2
    assert relay_once(db, SnsPublisher(arns, client=sns)) == 0  # nothing published twice by the relay
    bodies = []
    while msgs := sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=10).get("Messages", []):
        bodies += [json.loads(m["Body"]) for m in msgs]
        for m in msgs:
            sqs.delete_message(QueueUrl=q, ReceiptHandle=m["ReceiptHandle"])
    assert sorted(b["code"] for b in bodies) == ["ACTUAL-CLOCK-APP-SYNC-LAMBDA-001", "ACTUAL-CLOCK-CONFLICT-001"]
    clock_msg = next(b for b in bodies if b["code"] == "ACTUAL-CLOCK-APP-SYNC-LAMBDA-001")
    assert clock_msg["data"]["brand_id"] == "loc-a1" and clock_msg["data"]["clock"]["clock_in_action"]["source"] == "TEAM_HUB"
    conflict = next(b for b in bodies if b["code"] == "ACTUAL-CLOCK-CONFLICT-001")
    assert conflict["data"]["conflicts"][0]["attribute"] == "actual_clock.clock_in"


def test_publish_failure_keeps_message_for_retry(clocks, db):
    class Down:
        def publish(self, *a):
            raise ConnectionError("SNS unavailable")

    clocks.apply_batch(device(db), [punch(1)])
    assert relay_once(db, Down()) == 0
    (row,) = rows(db, "SELECT attempts, last_error, published_at FROM outbox")
    assert row["attempts"] == 1 and row["published_at"] is None and "SNS unavailable" in row["last_error"]
    ok = LogPublisher()
    assert relay_once(db, ok) == 1 and len(ok.sent) == 1


def test_inbound_offline_settings_employees_and_forecast(db):
    assert apply_message(db, "m1", {"code": "CORE_084", "data": {"brand_id": "loc-a2", "offline_settings":
                                                                 {"status": "INACTIVE", "start_date": "2020-01-01"}}}) == "APPLIED"
    assert rows(db, "SELECT offline_enabled FROM locations WHERE id='loc-a2'")[0]["offline_enabled"] is False
    assert apply_message(db, "m1", {"code": "CORE_084", "data": {}}) == "DUPLICATE"  # SQS redelivery
    assert apply_message(db, "m2", {"code": "EMPLOYEE-UPSERT", "data": {"user_id": "u900", "employee_id": "e900",
                                                                        "entries": [{"brand_id": "loc-a1"}, {"brand_id": "unknown"}]}}) == "APPLIED"
    assert rows(db, "SELECT location_id FROM employees WHERE employee_id='e900'") == [{"location_id": "loc-a1"}]
    shift = {"code": "FORECAST-CLOCK-UPSERT", "data": {"brand_id": "loc-a1", "employee_id": "e900", "shift_id": "s9",
                                                       "scheduled_start": "2026-12-17T09:00:00+00:00",
                                                       "scheduled_end": "2026-12-17T17:00:00+00:00", "version": 5}}
    assert apply_message(db, "m3", shift) == "APPLIED"
    older = {**shift, "data": {**shift["data"], "version": 4, "scheduled_end": "2026-12-17T12:00:00+00:00"}}
    assert apply_message(db, "m4", older) == "STALE"
    assert rows(db, "SELECT scheduled_end FROM forecast_clocks WHERE shift_id='s9'")[0]["scheduled_end"].hour == 17


def test_lpm_actual_clock_edits_are_not_echoed_back(db):
    msg = {"code": "ACTUAL-CLOCK-UPSERT", "data": {"brand_id": "loc-a1", "employee_id": "e100", "clock_id": "lpm-1",
                                                   "clock_in": "2026-12-15T09:00:00+00:00",
                                                   "clock_out": "2026-12-15T17:00:00+00:00", "version": 3}}
    assert apply_message(db, "m10", msg) == "APPLIED"
    assert apply_message(db, "m11", {**msg, "data": {**msg["data"], "version": 2}}) == "STALE"
    assert rows(db, "SELECT clock_in_source, status FROM actual_clocks WHERE id='lpm-1'") == \
        [{"clock_in_source": "LPM", "status": "CLOSED"}]
    assert rows(db, "SELECT 1 FROM outbox") == []  # loop prevention


def test_sqs_consumer_deletes_only_after_commit(db, aws):
    sqs = boto3.client("sqs")
    q = sqs.create_queue(QueueName="offline-clocks-sync")["QueueUrl"]
    sqs.send_message(QueueUrl=q, MessageBody=json.dumps({"code": "OFFLINE-CLOCK-SYNC-001", "data": {
        "group_id": "tenant-a", "brand_id": "loc-a1", "offline_settings": {"status": "ACTIVE", "start_date": "2020-01-01"}}}))
    sqs.send_message(QueueUrl=q, MessageBody=json.dumps({"code": "NOT-A-CODE", "data": {}}))
    assert consume_sqs(db, q, client=sqs, max_batches=1, wait_seconds=0) == 1
    attrs = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["ApproximateNumberOfMessagesNotVisible"])
    assert attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "1"  # unknown message left for redrive/DLQ


def test_same_location_id_in_two_tenants_is_never_guessed(db):
    """Location ids are unique per tenant only. A message without group_id is applied only if unambiguous."""
    with db.connection() as conn:
        for tenant in ("acme", "globex"):
            conn.execute("INSERT INTO locations(tenant_id, id, name) VALUES (%s, '1', %s)", (tenant, tenant))
    emp = {"code": "EMPLOYEE-UPSERT", "data": {"user_id": "u1", "employee_id": "z1", "entries": [{"brand_id": "1"}]}}
    assert apply_message(db, "amb-1", emp) == "IGNORED"  # brand "1" exists in two tenants: refuse to guess
    scoped = {**emp, "data": {**emp["data"], "group_id": "globex"}}
    assert apply_message(db, "amb-2", scoped) == "APPLIED"
    assert rows(db, "SELECT tenant_id, location_id FROM employees WHERE employee_id='z1'") == \
        [{"tenant_id": "globex", "location_id": "1"}]
