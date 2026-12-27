"""Runtime settings. Every default is a synthetic local value; nothing here is a real secret."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    issuer: str
    audience: str
    access_ttl_seconds: int
    refresh_ttl_seconds: int
    refresh_grace_seconds: int
    enroll_replay_seconds: int               # window in which the SAME enrollment request may recover its response
    key_dir: str
    admin_api_key: str
    max_skew_seconds: int
    late_sync_seconds: int
    duplicate_window_seconds: int
    outbox_relay_interval_seconds: float     # 0 disables the in-process relay
    sns_topic_arns: dict                     # logical topic -> SNS ARN; empty => log publisher (local)
    aws_endpoint_url: str | None
    fault_injection: bool                    # local only: honours X-Debug-Fault headers
    # Legacy ops (no capture metadata, clients < protocol 2). Default "quarantine": their capture scope is
    # uncertain, so they are preserved for review, never applied. "stable_device" is an explicit, time-boxed rollout
    # opt-in: apply them only for devices whose complete scope history is recorded and shows no change.
    # See docs/postgres-powersync/adr/ADR-002-legacy-capture-scope.md.
    legacy_capture_policy: str = "quarantine"

    @staticmethod
    def from_env() -> "Settings":
        topics = {}
        for logical, env in (("actual-clock-app-sync-lambda-notification", "SNS_TOPIC_APP_SYNC_ARN"),
                             ("actual-clock-conflict-notification", "SNS_TOPIC_CONFLICT_ARN")):
            if os.getenv(env):
                topics[logical] = os.environ[env]
        return Settings(
            database_url=os.getenv("DATABASE_URL", "postgresql://clock:clock-local-only@127.0.0.1:15435/clock"),
            issuer=os.getenv("JWT_ISSUER", "clock-poc-local"),
            # One audience shared by the API and the PowerSync service (client_auth.audience).
            audience=os.getenv("JWT_AUDIENCE", "clock-poc"),
            access_ttl_seconds=int(os.getenv("ACCESS_TOKEN_TTL_SECONDS", "600")),
            refresh_ttl_seconds=int(os.getenv("REFRESH_TOKEN_TTL_SECONDS", str(30 * 24 * 3600))),
            refresh_grace_seconds=int(os.getenv("REFRESH_GRACE_SECONDS", "60")),
            enroll_replay_seconds=int(os.getenv("ENROLL_REPLAY_SECONDS", "600")),
            key_dir=os.getenv("JWT_KEY_DIR", ".local/keys"),
            admin_api_key=os.getenv("ADMIN_API_KEY", "local-admin-key-not-a-secret"),
            max_skew_seconds=int(os.getenv("MAX_CLOCK_SKEW_SECONDS", "300")),
            late_sync_seconds=int(os.getenv("LATE_SYNC_SECONDS", str(72 * 3600))),
            duplicate_window_seconds=int(os.getenv("DUPLICATE_WINDOW_SECONDS", "120")),
            outbox_relay_interval_seconds=float(os.getenv("OUTBOX_RELAY_INTERVAL_SECONDS", "0")),
            sns_topic_arns=topics,
            aws_endpoint_url=os.getenv("AWS_ENDPOINT_URL") or None,
            fault_injection=os.getenv("FAULT_INJECTION_ENABLED", "") == "1",
            legacy_capture_policy=_legacy_policy(os.getenv("LEGACY_CAPTURE_POLICY", "quarantine")),
        )


def _legacy_policy(value: str) -> str:
    if value not in ("stable_device", "quarantine"):
        raise ValueError(f"LEGACY_CAPTURE_POLICY must be stable_device or quarantine, not {value!r}")
    return value
