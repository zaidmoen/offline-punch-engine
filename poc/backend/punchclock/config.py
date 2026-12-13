"""Runtime settings. Every value has a synthetic local default; nothing here is a real secret."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    table: str
    dynamodb_endpoint: str | None
    projection_dsn: str | None
    issuer: str
    audience: str
    access_ttl_seconds: int
    refresh_ttl_seconds: int
    refresh_grace_seconds: int
    key_dir: str
    admin_api_key: str
    max_skew_seconds: int
    late_sync_seconds: int
    # Hardening (Phase II). Defaults suit local runs and load tests; tighten per environment.
    push_rate_per_second: float = 20.0
    push_burst: int = 40
    pull_rate_per_second: float = 20.0
    pull_burst: int = 40
    max_body_bytes: int = 512 * 1024
    sse_heartbeat_seconds: float = 15.0
    sse_reconnect_ms: int = 3000
    sse_max_subscribers: int = 2000
    metrics_token: str | None = None
    contention_max_attempts: int = 8
    contention_base_ms: float = 10.0
    contention_cap_ms: float = 250.0
    batch_reads: bool = True

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            table=os.getenv("PUNCH_TABLE", "punchclock"),
            dynamodb_endpoint=os.getenv("DYNAMODB_ENDPOINT") or None,
            projection_dsn=os.getenv("PROJECTION_DSN") or None,
            issuer=os.getenv("JWT_ISSUER", "punchclock-poc-local"),
            # One audience shared by the write API and the PowerSync service (client_auth.audience).
            audience=os.getenv("JWT_AUDIENCE", "punchclock-poc"),
            access_ttl_seconds=int(os.getenv("ACCESS_TOKEN_TTL_SECONDS", "600")),
            refresh_ttl_seconds=int(os.getenv("REFRESH_TOKEN_TTL_SECONDS", str(30 * 24 * 3600))),
            refresh_grace_seconds=int(os.getenv("REFRESH_GRACE_SECONDS", "60")),
            key_dir=os.getenv("JWT_KEY_DIR", ".local/keys"),
            admin_api_key=os.getenv("ADMIN_API_KEY", "local-admin-key-not-a-secret"),
            max_skew_seconds=int(os.getenv("MAX_CLOCK_SKEW_SECONDS", "300")),
            late_sync_seconds=int(os.getenv("LATE_SYNC_SECONDS", str(72 * 3600))),
            push_rate_per_second=float(os.getenv("PUSH_RATE_PER_SECOND", "20")),
            push_burst=int(os.getenv("PUSH_BURST", "40")),
            pull_rate_per_second=float(os.getenv("PULL_RATE_PER_SECOND", "20")),
            pull_burst=int(os.getenv("PULL_BURST", "40")),
            max_body_bytes=int(os.getenv("MAX_BODY_BYTES", str(512 * 1024))),
            sse_heartbeat_seconds=float(os.getenv("SSE_HEARTBEAT_SECONDS", "15")),
            sse_reconnect_ms=int(os.getenv("SSE_RECONNECT_MS", "3000")),
            sse_max_subscribers=int(os.getenv("SSE_MAX_SUBSCRIBERS", "2000")),
            metrics_token=os.getenv("METRICS_TOKEN") or None,
            contention_max_attempts=int(os.getenv("CONTENTION_MAX_ATTEMPTS", "8")),
            contention_base_ms=float(os.getenv("CONTENTION_BASE_MS", "10")),
            contention_cap_ms=float(os.getenv("CONTENTION_CAP_MS", "250")),
            batch_reads=os.getenv("BATCH_READS", "1") != "0",
        )
