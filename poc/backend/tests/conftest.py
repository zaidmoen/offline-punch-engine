"""Test fixtures. Integration fixtures need the local stack (`docker compose up -d --wait dynamodb postgres`
from poc/); they are skipped, never faked, when it is not reachable."""
from __future__ import annotations

import os
import socket
import sys
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from urllib.parse import urlparse

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from punchclock.auth import AuthService, KeyRing  # noqa: E402
from punchclock.cli import seed  # noqa: E402
from punchclock.config import Settings  # noqa: E402
from punchclock.projection import Projector  # noqa: E402
from punchclock.store import Store  # noqa: E402

os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
DYNAMO = os.getenv("DYNAMODB_ENDPOINT", "http://127.0.0.1:18000")
PG = os.getenv("PROJECTION_DSN", "postgresql://poc:poc-local-only@127.0.0.1:15434/projection_test")


def _reachable(url: str) -> bool:
    u = urlparse(url)
    try:
        with socket.create_connection((u.hostname, u.port), timeout=1):
            return True
    except OSError:
        return False


needs_dynamo = pytest.mark.skipif(not _reachable(DYNAMO), reason="DynamoDB Local not reachable")
needs_pg = pytest.mark.skipif(not _reachable("tcp://" + PG.split("@")[-1].split("/")[0]),
                              reason="PostgreSQL not reachable")


class Clock:
    def __init__(self, now: datetime | None = None):
        self.now = now or datetime.now(timezone.utc)

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture(scope="session")
def keys() -> KeyRing:
    return KeyRing.generate()


@pytest.fixture
def settings() -> Settings:
    base = Settings.from_env()
    return replace(base, table="t" + uuid.uuid4().hex[:12], dynamodb_endpoint=DYNAMO, projection_dsn=PG,
                   issuer="test-issuer", audience="test-aud")


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(settings, clock) -> Store:
    s = Store(settings, clock=clock)
    s.create_table()
    seed(s)
    yield s
    s.db.delete_table(TableName=settings.table)


@pytest.fixture
def auth(settings, store, keys) -> AuthService:
    return AuthService(settings, store, keys)


@pytest.fixture
def enroll(auth):
    """enroll(tenant, location, kind, employee) -> (device_id, TokenPair, Identity)."""
    def _enroll(tenant="tenant-a", location="loc-a1", kind="kiosk", employee=None):
        code = auth.create_enrollment_code(tenant, location, kind, employee)
        device_id, tokens = auth.enroll(code, "test-device")
        return device_id, tokens, auth.verify(tokens.access_token)
    return _enroll


@pytest.fixture
def projector(settings) -> Projector:
    p = Projector(settings.projection_dsn)
    p.init_schema()
    p.truncate()
    return p


def punch_op(seq: int, employee: str = "e100", punch_type: str = "CLOCK_IN", device_time: datetime | None = None,
             offset_ms: int | None = None, op_id: str | None = None, punch_id: str | None = None) -> dict:
    return {"op_id": op_id or str(uuid.uuid4()), "seq": seq, "type": "PUNCH",
            "payload": {"punch_id": punch_id or str(uuid.uuid4()), "employee_id": employee, "punch_type": punch_type,
                        "device_time": (device_time or datetime.now(timezone.utc)).isoformat(),
                        "clock_offset_ms": offset_ms}}
