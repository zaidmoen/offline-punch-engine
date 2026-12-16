"""PostgreSQL access. One small connection pool; every business write is one explicit transaction."""
from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

_HERE = Path(__file__).resolve().parent
# In the container the schema is copied to /app/sql; in the repository it lives in pg-powersync/db.
SCHEMA = next(p for p in (_HERE.parent / "sql" / "01-schema.sql", _HERE.parent.parent / "db" / "01-schema.sql")
              if p.exists())


class Database:
    def __init__(self, url: str, min_size: int = 1, max_size: int = 10):
        self.url = url
        self.pool = ConnectionPool(url, min_size=min_size, max_size=max_size, open=False, timeout=5, check=ConnectionPool.check_connection,
                                   kwargs={"row_factory": dict_row, "autocommit": False, "connect_timeout": 3})

    def open(self) -> "Database":
        self.pool.open(wait=False)
        return self

    def close(self) -> None:
        self.pool.close()

    def connection(self):
        return self.pool.connection()

    def ping(self) -> bool:
        try:
            with self.connection() as conn:
                conn.execute("SELECT 1")
            return True
        except Exception:
            return False


def apply_schema(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(SCHEMA.read_text())
