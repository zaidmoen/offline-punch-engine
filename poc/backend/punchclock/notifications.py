"""In-process change-notification hub behind the Server-Sent Events endpoint.

A notification says only "feed (tenant, location) reached revision N". It is a hint: the client
still pulls by revision, so a lost, late, duplicated or reordered notification cannot lose or
duplicate data. Delivery semantics, all deliberate:

  * Coalescing / backpressure: each subscription holds one integer (the highest revision seen),
    not a queue. A slow reader receives the newest revision once; memory per subscriber is O(1).
  * Duplicates and reordering: a revision not above the last one offered is dropped.
  * One stream per device: a new subscription from the same device closes the previous one.
  * Bounded fan-out: subscribe() refuses beyond `max_subscribers` (the endpoint returns 503).

Scope: this hub fans out commits made by *this* API process. With several API instances a
commit on instance A is not announced to clients on instance B, so clients keep a fallback
pull. Production fan-out from DynamoDB Streams is described in docs/adr/ADR-004-event-driven-sync.md.
"""
from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass, field

from .domain import Identity


class HubFull(Exception):
    pass


@dataclass(eq=False)
class Subscription:
    tenant_id: str
    location_id: str
    device_id: str
    loop: asyncio.AbstractEventLoop
    latest: int
    delivered: int
    folded: int = 0
    closed_reason: str | None = None
    _event: asyncio.Event = field(default_factory=asyncio.Event)

    def offer(self, rev: int) -> bool:
        """Called from any thread with the hub lock held."""
        if rev <= self.latest or self.closed_reason:
            return False
        if self.latest > self.delivered:
            self.folded += 1  # an undelivered revision is replaced by a newer one
        self.latest = rev
        self.loop.call_soon_threadsafe(self._event.set)
        return True

    def close(self, reason: str) -> None:
        self.closed_reason = reason
        self.loop.call_soon_threadsafe(self._event.set)

    async def next(self, timeout: float) -> int | None:
        """Wait up to `timeout` seconds. Returns a new revision, or None on timeout/close."""
        if self.latest <= self.delivered and not self.closed_reason:
            try:
                await asyncio.wait_for(self._event.wait(), timeout)
            except TimeoutError:
                return None
        self._event.clear()
        if self.closed_reason or self.latest <= self.delivered:
            return None
        self.delivered = self.latest
        return self.latest

    def take_folded(self) -> int:
        n, self.folded = self.folded, 0
        return n


class NotificationHub:
    """ChangePublisher adapter for in-process Server-Sent Events subscribers."""

    def __init__(self, max_subscribers: int = 2000, metrics=None):
        self.max_subscribers = max_subscribers
        self.metrics = metrics
        self._lock = threading.Lock()
        self._by_feed: dict[tuple[str, str], set[Subscription]] = {}
        self._by_device: dict[tuple[str, str], Subscription] = {}

    def subscribe(self, ident: Identity, head_rev: int, loop: asyncio.AbstractEventLoop) -> Subscription:
        sub = Subscription(ident.tenant_id, ident.location_id, ident.device_id, loop, head_rev, head_rev)
        with self._lock:
            previous = self._by_device.pop((ident.tenant_id, ident.device_id), None)
            if previous:
                self._remove(previous)
                previous.close("replaced")
            if self.count_locked() >= self.max_subscribers:
                raise HubFull()
            self._by_feed.setdefault((ident.tenant_id, ident.location_id), set()).add(sub)
            self._by_device[(ident.tenant_id, ident.device_id)] = sub
        self._gauge()
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        with self._lock:
            if self._by_device.get((sub.tenant_id, sub.device_id)) is sub:
                del self._by_device[(sub.tenant_id, sub.device_id)]
            self._remove(sub)
        self._gauge()

    def publish(self, tenant: str, location: str, rev: int) -> None:
        with self._lock:
            subs = list(self._by_feed.get((tenant, location), ()))
            for sub in subs:
                sub.offer(rev)
        if self.metrics:
            self.metrics.notifications_published.inc()

    def disconnect_device(self, tenant: str, device: str, reason: str = "revoked") -> None:
        with self._lock:
            sub = self._by_device.pop((tenant, device), None)
            if sub:
                self._remove(sub)
        if sub:
            sub.close(reason)
        self._gauge()

    def count(self) -> int:
        with self._lock:
            return self.count_locked()

    def count_locked(self) -> int:
        return sum(len(s) for s in self._by_feed.values())

    def _remove(self, sub: Subscription) -> None:
        feed = self._by_feed.get((sub.tenant_id, sub.location_id))
        if feed:
            feed.discard(sub)
            if not feed:
                del self._by_feed[(sub.tenant_id, sub.location_id)]

    def _gauge(self) -> None:
        if self.metrics:
            self.metrics.sse_subscribers.set(self.count())
