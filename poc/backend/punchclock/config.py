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
        )
