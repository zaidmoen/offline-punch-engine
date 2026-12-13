"""DynamoDB Streams -> PostgreSQL projection against DynamoDB Local + PostgreSQL 16."""
import copy
import random
import time

import psycopg
import pytest

from punchclock.projection import Projector
from punchclock.reconcile import backfill, reconcile, status
from punchclock.store import enc
from punchclock.streams import StreamConsumer
from conftest import needs_dynamo, needs_pg, punch_op

pytestmark = [needs_dynamo, needs_pg]


@pytest.fixture
def consumer(settings, store, projector):
    arn = store.create_table()
    return StreamConsumer(settings, projector, arn)


def drain(consumer, expect: int, timeout=15.0) -> int:
    deadline, total = time.monotonic() + timeout, 0
    while time.monotonic() < deadline:
        total += consumer.poll_once()
        if total >= expect:
            return total
        time.sleep(0.1)
    return total


def rows(projector, tenant="tenant-a", location="loc-a1"):
    with projector.connect() as conn:
        return conn.execute("SELECT rev,id,employee_id FROM punches WHERE tenant_id=%s AND location_id=%s ORDER BY rev",
                            (tenant, location)).fetchall()


def all_stream_records(consumer):
    out = []
    for shard in consumer.shards():
        it = consumer.client.get_shard_iterator(StreamArn=consumer.arn, ShardId=shard["ShardId"],
                                                ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while it:
            resp = consumer.client.get_records(ShardIterator=it, Limit=1000)
            out += resp["Records"]
            if not resp["Records"]:
                break
            it = resp.get("NextShardIterator")
    return out


def test_stream_projection_end_to_end_and_lag(store, enroll, consumer, projector):
    _, _, ident = enroll()
    t0 = time.monotonic()
    store.push(ident, [punch_op(i, "e100" if i % 2 else "e101") for i in range(1, 11)])
    drain(consumer, 1)
    while len(rows(projector)) < 10 and time.monotonic() - t0 < 15:
        consumer.poll_once()
    lag_ms = (time.monotonic() - t0) * 1000
    assert [r[0] for r in rows(projector)] == list(range(1, 11))
    st = status(store, projector)
    feed = next(f for f in st["feeds"] if f["location_id"] == "loc-a1")
    assert feed["rev_lag"] == 0 and st["parked_poison_events"] == 0
    print(f"\nMEASURED local CDC catch-up for 10 punches (DynamoDB Local -> PG, polling runner): {lag_ms:.0f} ms")


def test_duplicate_and_out_of_order_delivery_converge(store, enroll, consumer, projector):
    _, _, ident = enroll()
    store.push(ident, [punch_op(i) for i in range(1, 9)])
    records = all_stream_records(consumer)
    punch_records = [r for r in records if r["dynamodb"]["NewImage"].get("kind", {}).get("S") == "punch"]
    assert len(punch_records) == 8
    shuffled = punch_records * 3  # every record delivered three times
    random.Random(7).shuffle(shuffled)
    for i in range(0, len(shuffled), 5):
        projector.apply_stream_records(shuffled[i:i + 5], "test-shard")
    assert [r[0] for r in rows(projector)] == list(range(1, 9))
    st = status(store, projector)
    assert next(f for f in st["feeds"] if f["location_id"] == "loc-a1")["projected_contiguous_rev"] == 8


def test_watermark_tracks_gaps_from_out_of_order(store, enroll, consumer, projector):
    _, _, ident = enroll()
    store.push(ident, [punch_op(i) for i in range(1, 5)])
    recs = sorted([r for r in all_stream_records(consumer) if r["dynamodb"]["NewImage"]["kind"]["S"] == "punch"],
                  key=lambda r: int(r["dynamodb"]["NewImage"]["rev"]["N"]))
    projector.apply_stream_records([recs[0], recs[2], recs[3]], "s")
    feed = lambda: next(f for f in status(store, projector)["feeds"] if f["location_id"] == "loc-a1")
    assert feed()["projected_contiguous_rev"] == 1 and feed()["projected_max_rev"] == 4 and feed()["rev_lag"] == 3
    projector.apply_stream_records([recs[1]], "s")
    assert feed()["projected_contiguous_rev"] == 4 and feed()["rev_lag"] == 0


def test_checkpoint_replay_is_idempotent(store, enroll, consumer, projector, settings):
    _, _, ident = enroll()
    store.push(ident, [punch_op(i) for i in range(1, 6)])
    drain(consumer, 5)
    before = rows(projector)
    assert len(before) == 5
    # Restart with the durable checkpoint: nothing re-applied.
    fresh = StreamConsumer(settings, projector, consumer.arn)
    assert fresh.poll_once() == 0
    # Operator replay: reset checkpoints, re-read everything from TRIM_HORIZON.
    projector.reset_checkpoints(consumer.arn)
    replay = StreamConsumer(settings, projector, consumer.arn)
    assert drain(replay, 1) > 0
    assert rows(projector) == before


def test_postgres_failure_does_not_advance_checkpoint(store, enroll, consumer, projector, settings):
    _, _, ident = enroll()
    store.push(ident, [punch_op(1)])
    broken = Projector("postgresql://poc:wrong-password@127.0.0.1:1/projection")
    failing = StreamConsumer(settings, broken, consumer.arn)
    with pytest.raises(psycopg.OperationalError):
        failing.poll_once()
    assert projector.checkpoints(consumer.arn) == {}
    # Recovery: a healthy consumer resumes from the (absent) checkpoint and projects everything.
    drain(consumer, 1)
    assert len(rows(projector)) == 1


def test_poison_events_are_parked_and_stream_continues(store, enroll, consumer, projector):
    _, _, ident = enroll()
    store.push(ident, [punch_op(1), punch_op(2)])
    recs = [r for r in all_stream_records(consumer) if r["dynamodb"]["NewImage"]["kind"]["S"] == "punch"]
    bad_version = copy.deepcopy(recs[0])
    bad_version["dynamodb"]["SequenceNumber"] = "999000001"
    bad_version["dynamodb"]["NewImage"]["schema_version"] = {"N": "99"}
    tampered = copy.deepcopy(recs[0])  # same punch id, different revision: integrity violation
    tampered["dynamodb"]["SequenceNumber"] = "999000002"
    tampered["dynamodb"]["NewImage"]["rev"] = {"N": "77"}
    removal = {"eventName": "REMOVE", "dynamodb": {"SequenceNumber": "999000003",
                                                   "Keys": enc({"pk": "FEED#tenant-a#loc-a1", "sk": "REV#000000000001"})}}
    applied = projector.apply_stream_records([recs[0], bad_version, tampered, removal, recs[1]], "shard-x")
    assert applied == 2
    assert [r[0] for r in rows(projector)] == [1, 2]
    with projector.connect() as conn:
        parked = conn.execute("SELECT sequence_number,error FROM cdc_dead_letters ORDER BY 1").fetchall()
    assert [p[0] for p in parked] == ["999000001", "999000002", "999000003"]
    assert status(store, projector)["parked_poison_events"] == 3


def test_projection_recovery_by_backfill_and_reconcile(store, enroll, consumer, projector):
    _, _, a = enroll("tenant-a", "loc-a1")
    _, _, b = enroll("tenant-b", "loc-b1")
    store.push(a, [punch_op(i) for i in range(1, 7)])
    store.push(b, [punch_op(1, "e200")])
    drain(consumer, 7)
    # Disaster: projection lost entirely.
    projector.truncate()
    report = reconcile(store, projector)
    assert report["missing_total"] == 7
    assert backfill(store, projector) == 7
    assert reconcile(store, projector)["missing_total"] == 0
    # Partial loss: delete two rows, repair from DynamoDB.
    with projector.connect() as conn:
        conn.execute("DELETE FROM punches WHERE tenant_id='tenant-a' AND rev IN (2,5)")
    report = reconcile(store, projector, repair=True)
    assert report["missing_total"] == 2 and report["repaired"] == 2
    assert reconcile(store, projector)["missing_total"] == 0 and len(rows(projector)) == 6


def test_postgres_is_never_written_by_the_api_path(store, enroll, projector):
    """Dual-write guard: the write path touches only DynamoDB; PostgreSQL changes only via CDC."""
    _, _, ident = enroll()
    store.push(ident, [punch_op(1)])
    assert rows(projector) == []
