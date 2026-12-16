"""Operations CLI: `python -m clockapi.cli seed | relay | consume-sqs <queue-url>`."""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone

import psycopg

from .config import Settings
from .db import Database, apply_schema

# Synthetic directory: two tenants (groups), three locations (brands), a few employees, today's forecast shifts.
LOCATIONS = [("tenant-a", "loc-a1", "Brand A1"), ("tenant-a", "loc-a2", "Brand A2"), ("tenant-b", "loc-b1", "Brand B1")]
EMPLOYEES = [("tenant-a", "loc-a1", "e100", "u100", "Avery"), ("tenant-a", "loc-a1", "e101", "u101", "Blake"),
             ("tenant-a", "loc-a1", "e102", "u102", "Casey"), ("tenant-a", "loc-a2", "e101", "u101", "Blake"),
             ("tenant-a", "loc-a2", "e103", "u103", "Devon"), ("tenant-b", "loc-b1", "e200", "u200", "Emery")]


def seed(url: str) -> None:
    apply_schema(url)
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    with psycopg.connect(url) as conn, conn.transaction():
        for tenant, loc, name in LOCATIONS:
            conn.execute("INSERT INTO locations(id, tenant_id, name, offline_enabled, offline_start_date) "
                         "VALUES (%s,%s,%s,true,'2020-01-01') ON CONFLICT (tenant_id, id) DO NOTHING", (loc, tenant, name))
        for tenant, loc, emp, user, name in EMPLOYEES:
            conn.execute("INSERT INTO employees(id, tenant_id, location_id, employee_id, user_id, display_name, position) "
                         "VALUES (%s,%s,%s,%s,%s,%s,'FOH') ON CONFLICT (id) DO NOTHING",
                         (f"{tenant}:{loc}:{emp}", tenant, loc, emp, user, name))
            shift = f"s-{loc}-{emp}-{today:%Y%m%d}"
            conn.execute("INSERT INTO forecast_clocks(id, tenant_id, location_id, employee_id, shift_id, position, "
                         "scheduled_start, scheduled_end, source_version) VALUES (%s,%s,%s,%s,%s,'FOH',%s,%s,1) "
                         "ON CONFLICT (id) DO NOTHING",
                         (f"{tenant}:{loc}:{shift}", tenant, loc, emp, shift, today, today + timedelta(hours=23, minutes=59)))


def main(argv: list[str]) -> int:
    s = Settings.from_env()
    cmd = argv[1] if len(argv) > 1 else ""
    if cmd == "seed":
        seed(s.database_url)
        print("schema applied and synthetic directory seeded")
    elif cmd == "relay":
        from .api import create_app  # reuse publisher selection
        app = create_app(s)
        db = Database(s.database_url).open()
        from .outbox import relay_once
        print("published", relay_once(db, app.state.publisher))
    elif cmd == "consume-sqs" and len(argv) > 2:
        from .inbound import consume_sqs
        db = Database(s.database_url).open()
        print("handled", consume_sqs(db, argv[2]))
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
