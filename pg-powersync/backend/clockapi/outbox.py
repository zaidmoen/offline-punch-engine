"""Transactional outbox relay: PostgreSQL outbox rows -> existing SNS topics (at-least-once).

Replaces the trigger that exists today ("AppSync DB dynamo stream -> ActualClockAppSyncLambda -> SNS"). The message
is written in the same transaction as the clock change, so a committed change can never miss its notification and
a rolled-back change can never emit one. Delivery is at-least-once; each message carries `dedup_key` as an SNS
message attribute so consumers can de-duplicate.

It runs inside the API process (OUTBOX_RELAY_INTERVAL_SECONDS > 0) because that needs no new deployable; with
several API replicas, FOR UPDATE SKIP LOCKED keeps them from publishing the same row concurrently. It can equally
be run as a scheduled Lambda; that choice does not change the code.
"""
from __future__ import annotations

import json
import logging
import threading
from typing import Protocol

from .db import Database

log = logging.getLogger("clockapi.outbox")


class Publisher(Protocol):
    def publish(self, topic: str, message: dict, dedup_key: str) -> None: ...


class LogPublisher:
    """Local default when no SNS topic ARNs are configured: logs and keeps a copy for inspection."""

    def __init__(self):
        self.sent: list[tuple[str, dict, str]] = []

    def publish(self, topic: str, message: dict, dedup_key: str) -> None:
        self.sent.append((topic, message, dedup_key))
        log.info("outbox -> %s %s %s", topic, message.get("code"), dedup_key)


class SnsPublisher:
    def __init__(self, topic_arns: dict, client=None, endpoint_url: str | None = None):
        import boto3
        self.arns = topic_arns
        self.sns = client or boto3.client("sns", endpoint_url=endpoint_url)

    def publish(self, topic: str, message: dict, dedup_key: str) -> None:
        self.sns.publish(TopicArn=self.arns[topic], Message=json.dumps(message),
                         MessageAttributes={"code": {"DataType": "String", "StringValue": message["code"]},
                                            "dedup_key": {"DataType": "String", "StringValue": dedup_key}})


def relay_once(db: Database, publisher: Publisher, limit: int = 100) -> int:
    """Publish up to `limit` unpublished rows in id order. A failed row stops the run (keeps per-clock order)."""
    published = 0
    with db.connection() as conn, conn.transaction():
        rows = conn.execute("SELECT id, topic, dedup_key, payload FROM outbox WHERE published_at IS NULL "
                            "ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED", (limit,)).fetchall()
        for r in rows:
            try:
                publisher.publish(r["topic"], r["payload"], r["dedup_key"])
            except Exception as exc:  # leave it unpublished; next run retries
                conn.execute("UPDATE outbox SET attempts = attempts + 1, last_error = %s WHERE id = %s",
                             (str(exc)[:500], r["id"]))
                log.warning("outbox publish failed for %s: %s", r["dedup_key"], exc)
                break
            conn.execute("UPDATE outbox SET published_at = now(), attempts = attempts + 1 WHERE id = %s", (r["id"],))
            published += 1
    return published


class RelayThread(threading.Thread):
    def __init__(self, db: Database, publisher: Publisher, interval: float):
        super().__init__(daemon=True, name="outbox-relay")
        self.db, self.publisher, self.interval = db, publisher, interval
        self.stop_event = threading.Event()

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                while relay_once(self.db, self.publisher):
                    pass
            except Exception as exc:  # database down: keep the thread alive, retry next tick
                log.warning("outbox relay error: %s", exc)
            self.stop_event.wait(self.interval)
