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


def device(db, tenant="tenant-a", location="loc-a1") -> Identity:
    """Registers a device row directly (auth flow is tested separately) and returns its server identity."""
    dev = "dev_" + uuid.uuid4().hex[:12]
    with db.connection() as conn:
        conn.execute("INSERT INTO devices(id, tenant_id, location_id, label) VALUES (%s,%s,%s,'test')", (dev, tenant, location))
    return Identity(tenant, location, dev, uuid.uuid4().hex[:24])


def punch(seq: int, employee: str = "e100", kind: str = "CLOCK_IN", at: datetime | None = None, **extra) -> dict:
    return {"op_id": str(uuid.uuid4()), "seq": seq,
            "payload": {"punch_id": str(uuid.uuid4()), "employee_id": employee, "punch_type": kind,
                        "device_time": (at or datetime.now(timezone.utc)).isoformat(), **extra}}


def rows(db, sql: str, *params):
    with db.connection() as conn:
        return conn.execute(sql, params).fetchall()
