"""Database connection and a minimal migration runner for the warehouse.

Migrations are the numbered files in sql/. Each is applied once, in name
order, inside its own transaction, and recorded in schema_migrations.
"""

from __future__ import annotations

from pathlib import Path

import psycopg

from pipeline.config import Settings

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
# Any fixed number works; every migrator uses the same one, so only one at a time runs.
MIGRATION_LOCK_ID = 7_201_001


def connect(settings: Settings) -> psycopg.Connection[tuple[object, ...]]:
    """Open a connection. psycopg starts a transaction on the first statement;
    nothing is saved until the caller commits."""
    return psycopg.connect(**settings.warehouse_connect_kwargs(), connect_timeout=10)  # type: ignore[arg-type]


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
