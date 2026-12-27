"""Fixtures. Integration tests need the stack's PostgreSQL (`docker compose up -d postgres` in pg-powersync/).
They are SKIPPED, never faked, when it is not reachable. Each test gets a freshly reset `clock_test` database."""
from __future__ import annotations

import os
import socket
import sys
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from urllib.parse import urlparse

import psycopg
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from clockapi.auth import AuthService, KeyRing  # noqa: E402
from clockapi.cli import seed  # noqa: E402
from clockapi.clocks import ClockService  # noqa: E402
from clockapi.config import Settings  # noqa: E402
from clockapi.db import Database  # noqa: E402
from clockapi.domain import Identity  # noqa: E402

TEST_DB = os.getenv("TEST_DATABASE_URL", "postgresql://clock:clock-local-only@127.0.0.1:15435/clock_test")


def _reachable(url: str) -> bool:
    u = urlparse(url)
    try:
        with socket.create_connection((u.hostname, u.port), timeout=1):
            return True
    except OSError:
        return False


# Locally, integration tests are skipped when PostgreSQL is down. In verification runs set REQUIRE_DATABASE=1: an
# unreachable database is then a hard failure, so a CI job can never pass with every integration test skipped.
if os.getenv("REQUIRE_DATABASE") == "1" and not _reachable(TEST_DB):
    raise RuntimeError(f"REQUIRE_DATABASE=1 but PostgreSQL is not reachable at {urlparse(TEST_DB).hostname}:{urlparse(TEST_DB).port}")
needs_pg = pytest.mark.skipif(not _reachable(TEST_DB), reason="PostgreSQL not reachable")


@pytest.fixture(scope="session")
def keys() -> KeyRing:
    return KeyRing.generate()


@pytest.fixture
def settings() -> Settings:
    return replace(Settings.from_env(), database_url=TEST_DB, outbox_relay_interval_seconds=0,
                   sns_topic_arns={}, fault_injection=True)


@pytest.fixture
def db(settings):
    with psycopg.connect(TEST_DB, autocommit=True) as conn:
        conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    seed(TEST_DB)
    database = Database(TEST_DB, max_size=20).open()
    database.pool.wait()
    yield database
    database.close()


@pytest.fixture
def clocks(settings, db) -> ClockService:
    return ClockService(settings, db)


@pytest.fixture
def auth(settings, db, keys) -> AuthService:
    return AuthService(settings, db, keys)


def device(db, tenant="tenant-a", location="loc-a1", enrolled_days_ago: int = 7, history_complete: bool = True) -> Identity:
    """Registers a device row directly (auth flow is tested separately) and returns its server identity.
    Enrolled a week ago by default, like a real tablet, so ops recorded earlier today are not "older than the
    device identity" (that restrictive check applies to legacy ops, see domain.scope_decision).
    history_complete=False models a device created before scope tracking existed (R5)."""
    dev = "dev_" + uuid.uuid4().hex[:12]
    with db.connection() as conn:
        conn.execute("INSERT INTO devices(id, tenant_id, location_id, label, created_at, scope_history_complete) "
                     "VALUES (%s,%s,%s,'test', now() - make_interval(days => %s), %s)",
                     (dev, tenant, location, enrolled_days_ago, history_complete))
    return Identity(tenant, location, dev, uuid.uuid4().hex[:24])


def move_device(db, ident: Identity, location: str, tenant: str | None = None) -> Identity:
    """Server-side reassignment of the device RECORD (the trigger stamps scope_changed_at). Returns the identity a
    refreshed token would carry."""
    with db.connection() as conn:
        conn.execute("UPDATE devices SET location_id=%s, tenant_id=coalesce(%s, tenant_id) WHERE id=%s",
                     (location, tenant, ident.device_id))
    return Identity(tenant or ident.tenant_id, location, ident.device_id, ident.session_id)


def capture(ident: Identity, location: str | None = None, tenant: str | None = None) -> dict:
    """Capture scope as a protocol-2 client stamps it at punch time."""
    return {"tenant_id": tenant or ident.tenant_id, "location_id": location or ident.location_id, "device_id": ident.device_id}


def punch(seq: int, employee: str = "e100", kind: str = "CLOCK_IN", at: datetime | None = None,
          capture: dict | None = None, **extra) -> dict:
    """An upload op. Without `capture` it is a legacy (protocol-1) op, exactly as older clients queue it."""
    op = {"op_id": str(uuid.uuid4()), "seq": seq,
          "payload": {"punch_id": str(uuid.uuid4()), "employee_id": employee, "punch_type": kind,
                      "device_time": (at or datetime.now(timezone.utc)).isoformat(), **extra}}
    if capture is not None:
        op["capture"] = capture
    return op


def set_employee_status(db, employee: str, status: str, tenant="tenant-a", location="loc-a1") -> None:
    with db.connection() as conn:
        conn.execute("UPDATE employees SET status=%s WHERE tenant_id=%s AND location_id=%s AND employee_id=%s",
                     (status, tenant, location, employee))


def rows(db, sql: str, *params):
    with db.connection() as conn:
        return conn.execute(sql, params).fetchall()
