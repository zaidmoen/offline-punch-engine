"""Structured logs, W3C trace context and Prometheus metrics.

Rules enforced here rather than at each call site:
  * Logs are JSON, one event per line, and never contain credentials: any field whose name looks
    sensitive is replaced, and JWT-shaped strings are masked wherever they appear.
  * Metric labels are low-cardinality only (route, status, result code). Operation, punch, employee
    and device identifiers belong in logs, never in labels.
  * Trace context follows W3C `traceparent`, so an OpenTelemetry collector can adopt it later
    without changing clients (see docs/adr/ADR-005-observability.md).
"""
from __future__ import annotations

import contextvars
import json
import logging
import re
import secrets
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

# ------------------------------------------------------------------------------------------ redaction
_SENSITIVE_KEY = re.compile(r"(token|secret|password|authorization|cookie|enrollment_code|refresh|api_key)", re.I)
_JWT = re.compile(r"eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}")
REDACTED = "[REDACTED]"


def redact(value: Any, key: str = "") -> Any:
    if key and _SENSITIVE_KEY.search(key):
        return REDACTED
    if isinstance(value, dict):
        return {k: redact(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return _JWT.sub(REDACTED, value)
    return value


# ------------------------------------------------------------------------------------------ tracing
_TRACEPARENT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


@dataclass(frozen=True)
class TraceContext:
    trace_id: str
    span_id: str
    parent_span_id: str | None = None

    @staticmethod
    def from_header(header: str | None) -> "TraceContext":
        """Continue the caller's trace when the header is valid; otherwise start a new one.
        A malformed header is ignored (never trusted, never echoed)."""
        m = _TRACEPARENT.match(header or "")
        if m and m.group(1) != "0" * 32 and m.group(2) != "0" * 16:
            return TraceContext(m.group(1), secrets.token_hex(8), m.group(2))
        return TraceContext(secrets.token_hex(16), secrets.token_hex(8))

    def header(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-01"


current_trace: contextvars.ContextVar[TraceContext | None] = contextvars.ContextVar("current_trace", default=None)


# ------------------------------------------------------------------------------------------ logging
class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        event: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname.lower(), "logger": record.name, "msg": _JWT.sub(REDACTED, record.getMessage()),
        }
        trace = current_trace.get()
        if trace:
            event["trace_id"], event["span_id"] = trace.trace_id, trace.span_id
        fields = getattr(record, "fields", None)
        if fields:
            event.update(redact(fields))
        if record.exc_info:
            event["error"] = _JWT.sub(REDACTED, self.formatException(record.exc_info).splitlines()[-1])
        return json.dumps(event, default=str, separators=(",", ":"))


def configure_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    if any(isinstance(h.formatter, JsonFormatter) for h in root.handlers):
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root.handlers[:] = [handler]
    root.setLevel(level)


def log_event(logger: logging.Logger, msg: str, level: int = logging.INFO, **fields: Any) -> None:
    logger.log(level, msg, extra={"fields": fields})


# ------------------------------------------------------------------------------------------ metrics
LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class Metrics:
    """All server-side sync metrics. One registry per app instance keeps tests independent."""

    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.http_requests = Counter("punch_http_requests_total", "HTTP requests", ["route", "method", "status"],
                                     registry=r)
        self.http_latency = Histogram("punch_http_request_duration_seconds", "HTTP latency", ["route"],
                                      buckets=LATENCY_BUCKETS, registry=r)
        self.op_results = Counter("punch_ops_total", "Per-operation push results", ["status", "code"], registry=r)
        self.contention_retries = Counter("punch_contention_retries_total",
                                          "Server-side transaction retries after a counter/state conflict", registry=r)
        self.backend_errors = Counter("punch_backend_errors_total", "Classified backend failures", ["kind"],
                                      registry=r)
        self.auth_failures = Counter("punch_auth_failures_total", "Rejected credentials", ["code"], registry=r)
        self.rate_limited = Counter("punch_rate_limited_total", "Requests refused by the rate limiter", ["route"],
                                    registry=r)
        self.pull_changes = Histogram("punch_pull_changes", "Changes returned per pull page",
                                      buckets=(0, 1, 5, 20, 50, 100, 200, 500), registry=r)
        self.sse_subscribers = Gauge("punch_sse_subscribers", "Open change-notification streams", registry=r)
        self.notifications_published = Counter("punch_notifications_published_total",
                                               "Feed revisions published to the notification hub", registry=r)
        self.notifications_sent = Counter("punch_notifications_sent_total", "Notification events written to streams",
                                          registry=r)
        self.notifications_coalesced = Counter("punch_notifications_coalesced_total",
                                               "Revisions folded into a later notification (backpressure)",
                                               registry=r)
        self.reconcile_mismatches = Gauge("punch_reconcile_mismatches", "Mismatches found by the last reconcile",
                                          ["kind"], registry=r)


class Stopwatch:
    def __init__(self) -> None:
        self.start = time.perf_counter()

    def seconds(self) -> float:
        return time.perf_counter() - self.start


class CdcMetrics:
    """Metrics exported by the CDC projector process (`cli run-cdc`, CDC_METRICS_PORT)."""

    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.records_applied = Counter("punch_cdc_records_applied_total", "Stream records applied", registry=r)
        self.poison = Counter("punch_cdc_poison_records_total", "Stream records parked as dead letters", registry=r)
        self.poll_failures = Counter("punch_cdc_poll_failures_total", "Failed poll passes (nothing committed)",
                                     registry=r)
        self.lag_seconds = Gauge("punch_cdc_lag_seconds",
                                 "Now minus creation time of the last applied stream record", registry=r)
        self.batch_duration = Histogram("punch_cdc_batch_duration_seconds", "Time to apply one page of records",
                                        buckets=LATENCY_BUCKETS, registry=r)
