"""Database connection and a minimal migration runner for the warehouse.

Migrations are the numbered files in sql/. Each is applied once, in name
order, inside its own transaction, and recorded in schema_migrations.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from pipeline.config import Settings

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
# Any fixed number works; every migrator uses the same one, so only one at a time runs.
MIGRATION_LOCK_ID = 7_201_001


def connect(settings: Settings) -> psycopg.Connection[tuple[object, ...]]:
    """Open a connection in autocommit mode (ADR 0023).

    Every atomic unit of work is written as an explicit `with conn.transaction():`
    block, which commits when the block ends and rolls back if it raises.
    Autocommit matters: on a default (non-autocommit) psycopg connection, the
    first statement silently opens a transaction, and every later
    `conn.transaction()` block becomes only a savepoint inside it, so nothing
    is really committed until the connection is closed. A crash after a
    "committed" block would then lose it (found and fixed in M4; regression test
    `test_raw_pages_of_a_finished_stream_survive_a_later_failure`).
    """
    options: dict[str, Any] = {
        **settings.warehouse_connect_kwargs(),
        "connect_timeout": 10,  # fail fast if the database is unreachable
        "autocommit": True,
    }
    return psycopg.connect(**options)


def migrate(conn: psycopg.Connection[tuple[object, ...]], sql_dir: Path = SQL_DIR) -> list[str]:
    """Apply pending migrations; return the names applied in this call."""
    applied_now: list[str] = []
    with conn.transaction():
        # Two Airflow tasks starting at once must not both apply 001: an advisory
        # lock makes the second wait until the first has finished.
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_ID,))
        conn.execute(
            """CREATE TABLE IF NOT EXISTS schema_migrations (
                   version    text PRIMARY KEY,
                   applied_at timestamptz NOT NULL DEFAULT now())"""
        )
        done = {row[0] for row in conn.execute("SELECT version FROM schema_migrations")}
        for path in sorted(sql_dir.glob("[0-9][0-9][0-9]_*.sql")):
            if path.name in done:
                continue
            # A savepoint per file: if one fails, nothing of it is kept and the
            # error stops the whole run (the outer transaction rolls back).
            with conn.transaction():
                conn.execute(path.read_text())
                conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.name,))
            applied_now.append(path.name)
    return applied_now


DASHBOARD_ROLE = "dashboard_reader"  # created by migration 005


def set_dashboard_password(
    conn: psycopg.Connection[Any], password: str, role: str = DASHBOARD_ROLE
) -> None:
    """Give the read-only dashboard role its password (idempotent).

    `ALTER ROLE ... PASSWORD` can't take a bind parameter, so the password is
    quoted client-side by psycopg (`sql.Literal`), never pasted into a string.
    PostgreSQL stores it as a SCRAM hash.
    """
    if not password:
        raise ValueError("empty password")
    conn.execute(
        sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(role), sql.Literal(password))
    )
