"""Pure unit tests for Phase II components. No infrastructure needed."""
import asyncio
import json
import logging
import threading

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from punchclock.domain import Identity
from punchclock.errors import classify
from punchclock.notifications import HubFull, NotificationHub
from punchclock.observability import REDACTED, JsonFormatter, TraceContext, redact
from punchclock.ratelimit import RateLimiter

JWT = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJkZXZpY2UifQ.c2lnbmF0dXJlLXZhbHVl"


def ident(device="d1", tenant="t1", location="l1"):
    return Identity(tenant, "o1", location, device, "kiosk", "s-" + device)


# ------------------------------------------------------------------------------- notifications
def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def test_notifications_coalesce_and_ignore_duplicates_and_reordering():
    async def scenario():
        hub = NotificationHub()
        sub = hub.subscribe(ident(), head_rev=5, loop=asyncio.get_running_loop())
        for rev in (6, 7, 7, 6, 9, 8):  # duplicate, reordered and late revisions
            hub.publish("t1", "l1", rev)
        await asyncio.sleep(0)
        first = await sub.next(0.5)
        folded = sub.take_folded()
        nothing = await sub.next(0.05)
        hub.publish("t1", "l1", 9)  # duplicate of what was delivered
        again = await sub.next(0.05)
        return first, folded, nothing, again

    first, folded, nothing, again = run(scenario())
    assert first == 9            # newest revision only: one wake-up for a burst
    assert folded == 2           # 6 and 7 were folded into 9; 7, 6 and 8 were stale
    assert nothing is None and again is None


def test_notifications_are_scoped_to_tenant_and_location():
    async def scenario():
        hub = NotificationHub()
        loop = asyncio.get_running_loop()
        a = hub.subscribe(ident("d1", "t1", "l1"), 0, loop)
        b = hub.subscribe(ident("d2", "t2", "l1"), 0, loop)
        c = hub.subscribe(ident("d3", "t1", "l2"), 0, loop)
        hub.publish("t1", "l1", 1)
        return await a.next(0.2), await b.next(0.05), await c.next(0.05)

    assert run(scenario()) == (1, None, None)


def test_one_stream_per_device_and_bounded_fan_out():
    async def scenario():
        hub = NotificationHub(max_subscribers=2)
        loop = asyncio.get_running_loop()
        old = hub.subscribe(ident("d1"), 0, loop)
        new = hub.subscribe(ident("d1"), 0, loop)
        hub.subscribe(ident("d2"), 0, loop)
        with pytest.raises(HubFull):
            hub.subscribe(ident("d3"), 0, loop)
        hub.disconnect_device("t1", "d2")
        return old.closed_reason, new.closed_reason, hub.count()

    assert run(scenario()) == ("replaced", None, 1)


def test_publish_from_worker_threads_wakes_async_subscriber():
    async def scenario():
        hub = NotificationHub()
        sub = hub.subscribe(ident(), 0, asyncio.get_running_loop())
        threads = [threading.Thread(target=hub.publish, args=("t1", "l1", r)) for r in range(1, 51)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return await sub.next(1.0)

    assert run(scenario()) == 50


# ------------------------------------------------------------------------------- rate limiting
def test_token_bucket_allows_burst_then_refills():
    now = [0.0]
    limiter = RateLimiter(rate_per_second=2, burst=3, clock=lambda: now[0])
    key = ("push", "t1", "d1")
    assert [limiter.acquire(key) for _ in range(3)] == [0, 0, 0]
    wait = limiter.acquire(key)
    assert wait == pytest.approx(0.5)
    assert limiter.acquire(("push", "t1", "d2")) == 0  # another device is unaffected
    now[0] += 0.5
    assert limiter.acquire(key) == 0
    assert RateLimiter.retry_after(0.01) == 1


# ------------------------------------------------------------------------------- tracing and logs
def test_traceparent_is_continued_when_valid_and_replaced_when_not():
    parent = "00-" + "a" * 32 + "-" + "b" * 16 + "-01"
    t = TraceContext.from_header(parent)
    assert t.trace_id == "a" * 32 and t.parent_span_id == "b" * 16 and t.span_id != "b" * 16
    for bad in (None, "", "garbage", "00-" + "0" * 32 + "-" + "b" * 16 + "-01", "01-x-y-z"):
        fresh = TraceContext.from_header(bad)
        assert len(fresh.trace_id) == 32 and fresh.parent_span_id is None
    assert TraceContext.from_header(t.header()).trace_id == t.trace_id


def test_logs_never_contain_credentials():
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "token was " + JWT, None, None)
    record.fields = {"refresh_token": "abc.secret", "Authorization": "Bearer " + JWT, "op_id": "op-1",
                     "nested": {"enrollment_code": "ABCD-1234", "detail": "header " + JWT}}
    line = JsonFormatter().format(record)
    event = json.loads(line)
    assert JWT not in line and "abc.secret" not in line and "ABCD-1234" not in line
    assert event["refresh_token"] == REDACTED and event["nested"]["enrollment_code"] == REDACTED
    assert event["op_id"] == "op-1"  # operational identifiers stay searchable
    assert redact({"password": "p"}) == {"password": REDACTED}


# ------------------------------------------------------------------------------- error classification
def client_error(code):
    return ClientError({"Error": {"Code": code, "Message": "injected"}}, "Op")


def test_transient_store_failures_are_classified_and_business_errors_are_not():
    assert classify(client_error("ProvisionedThroughputExceededException")).kind == "throttled"
    assert classify(client_error("ThrottlingException")).retry_after_seconds == 1
    assert classify(client_error("InternalServerError")).kind == "unavailable"
    assert classify(EndpointConnectionError(endpoint_url="http://x")).kind == "unreachable"
    assert classify(client_error("ConditionalCheckFailedException")) is None
    assert classify(client_error("ValidationException")) is None
    assert classify(ValueError("bug")) is None
