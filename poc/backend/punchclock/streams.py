"""Local DynamoDB Streams consumer with durable checkpoints (stand-in for the Lambda event source
mapping when running against DynamoDB Local). Production uses projection.lambda_handler.

Checkpoint = last sequence number committed together with its projected rows. On restart each
shard resumes AFTER that sequence number; shards without a checkpoint start at TRIM_HORIZON.
Parent shards are drained before children to preserve per-item order.
"""
from __future__ import annotations

import logging
import random
import time

import boto3
from botocore.exceptions import ClientError

from .config import Settings
from .observability import CdcMetrics
from .projection import Projector

log = logging.getLogger("punchclock.streams")


class StreamConsumer:
    def __init__(self, settings: Settings, projector: Projector, stream_arn: str, client=None,
                 metrics: CdcMetrics | None = None):
        self.projector = projector
        self.metrics = metrics
        self.arn = stream_arn
        self.client = client or boto3.client("dynamodbstreams", endpoint_url=settings.dynamodb_endpoint)
        self.iterators: dict[str, str] = {}
        self.failures = 0

    def shards(self) -> list[dict]:
        out, args = [], {"StreamArn": self.arn}
        while True:
            desc = self.client.describe_stream(**args)["StreamDescription"]
            out.extend(desc["Shards"])
            last = desc.get("LastEvaluatedShardId")
            if not last:
                return out
            args["ExclusiveStartShardId"] = last

    def _iterator(self, shard_id: str, checkpoint: str | None) -> str:
        if checkpoint:
            return self.client.get_shard_iterator(StreamArn=self.arn, ShardId=shard_id,
                                                  ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                                                  SequenceNumber=checkpoint)["ShardIterator"]
        return self.client.get_shard_iterator(StreamArn=self.arn, ShardId=shard_id,
                                              ShardIteratorType="TRIM_HORIZON")["ShardIterator"]

    def poll_once(self, limit: int = 100) -> int:
        """One pass over all open shards. Returns number of records applied."""
        checkpoints = self.projector.checkpoints(self.arn)
        closed = {s for s, (_, c) in checkpoints.items() if c}
        total = 0
        shards = self.shards()
        known = {s["ShardId"] for s in shards}
        for shard in shards:
            sid = shard["ShardId"]
            parent = shard.get("ParentShardId")
            if sid in closed or (parent and parent not in closed and parent in known):
                continue
            try:
                if sid not in self.iterators:
                    self.iterators[sid] = self._iterator(sid, checkpoints.get(sid, (None, False))[0])
                resp = self.client.get_records(ShardIterator=self.iterators[sid], Limit=limit)
            except ClientError as exc:
                code = exc.response["Error"]["Code"]
                if code == "ExpiredIteratorException":
                    self.iterators.pop(sid, None)  # re-acquire from durable checkpoint next pass
                    continue
                if code == "TrimmedDataAccessException":
                    # Checkpoint older than 24h retention: records lost from the stream, NOT from
                    # DynamoDB. Operator runs `cli reconcile --repair` (or backfill) then resets.
                    log.critical("shard %s trimmed past checkpoint; projection requires reconciliation", sid)
                    raise
                raise
            records = resp.get("Records", [])
            if records:
                started = time.perf_counter()
                applied = self.projector.apply_stream_records(records, sid, self.arn)
                total += applied
                if self.metrics:
                    self.metrics.batch_duration.observe(time.perf_counter() - started)
                    self.metrics.records_applied.inc(applied)
                    self.metrics.poison.inc(len(records) - applied)
                    created = records[-1]["dynamodb"].get("ApproximateCreationDateTime")
                    if hasattr(created, "timestamp"):
                        created = created.timestamp()
                    if isinstance(created, (int, float)):
                        self.metrics.lag_seconds.set(max(0.0, time.time() - created))
            nxt = resp.get("NextShardIterator")
            if nxt:
                self.iterators[sid] = nxt
            else:
                with self.projector.connect() as conn:
                    self.projector.save_checkpoint(conn, self.arn, sid, None, closed=True)
                self.iterators.pop(sid, None)
        return total

    def run_forever(self, idle_sleep: float = 0.2) -> None:
        while True:
            try:
                applied = self.poll_once()
                self.failures = 0
                if not applied and self.metrics:
                    self.metrics.lag_seconds.set(0)  # caught up: nothing left to apply
                if not applied:
                    time.sleep(idle_sleep)
            except Exception:
                # Transient (e.g. PostgreSQL down): nothing committed, iterators discarded,
                # resume from the durable checkpoint after capped exponential backoff with jitter.
                self.failures += 1
                self.iterators.clear()
                if self.metrics:
                    self.metrics.poll_failures.inc()
                delay = random.uniform(0, min(30.0, 0.5 * 2 ** self.failures))
                log.exception("stream poll failed (attempt %d); retrying in %.1fs", self.failures, delay)
                time.sleep(delay)
