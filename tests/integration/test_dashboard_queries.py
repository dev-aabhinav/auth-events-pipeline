"""Every Grafana panel's SQL runs, as the dashboard's read-only role (M7).

Grafana macros are replaced with plain SQL the way Grafana expands them
(`$__timeFilter(col)` → `col BETWEEN '<from>' AND '<to>'`), then each query
runs under `SET LOCAL ROLE dashboard_reader` on a migrated test database with
a few rows. A typo, a missing column or a missing GRANT fails here instead of
showing as a red panel.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from pipeline import summaries as su
from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.partitions import ensure_partitions

pytestmark = pytest.mark.integration

DASHBOARD = Path(__file__).resolve().parents[2] / "deploy/grafana/dashboards/auth-events.json"
NOW = datetime.now(UTC).replace(microsecond=0)
FROM, TO = NOW - timedelta(days=3), NOW


def expand_macros(query: str) -> str:
    """The subset of Grafana's PostgreSQL macros the dashboard uses."""
    query = re.sub(
        r"\$__timeFilter\((\w+)\)",
        rf"\1 BETWEEN '{FROM.isoformat()}' AND '{TO.isoformat()}'",
        query,
    )
    query = query.replace("$__timeFrom()", f"'{FROM.isoformat()}'")
    query = query.replace("$__timeTo()", f"'{TO.isoformat()}'")
    assert "$__" not in query, f"unhandled macro in: {query}"
    return query


def panel_queries() -> list[tuple[str, str]]:
    dashboard = json.loads(DASHBOARD.read_text())
    return [
        (panel["title"], target["rawSql"])
        for panel in dashboard["panels"]
        for target in panel.get("targets", [])
    ]


@pytest.fixture(scope="module")
def conn(test_database: Settings) -> Iterator[psycopg.Connection[Any]]:
    with connect(test_database) as connection:
        migrate(connection)
        today = NOW.date()
        ensure_partitions(connection, {today})
        connection.execute(
            """INSERT INTO fact_auth_events (event_date, event_key, stream, event_time, realm,
                   realm_id, event_type, category, user_id, run_id)
               VALUES (%s, 'k-dash', 'user', %s, 'demo', 'r1', 'LOGIN', 'success', 'u1', 'run')
               ON CONFLICT DO NOTHING""",
            (today, NOW - timedelta(minutes=1)),
        )
        su.rebuild_summaries(connection, today - timedelta(days=2), today)
        yield connection
        connection.execute("TRUNCATE fact_auth_events")


@pytest.mark.parametrize(("title", "query"), panel_queries(), ids=[t for t, _ in panel_queries()])
def test_panel_query_runs_as_the_dashboard_role(
    conn: psycopg.Connection[Any], title: str, query: str
) -> None:
    with conn.transaction(force_rollback=True):
        conn.execute("SET LOCAL ROLE dashboard_reader")
        conn.execute(expand_macros(query)).fetchall()


def test_the_logins_panel_sees_the_row(conn: psycopg.Connection[Any]) -> None:
    query = dict(panel_queries())["Logins (24 h)"]
    with conn.transaction(force_rollback=True):
        conn.execute("SET LOCAL ROLE dashboard_reader")
        assert conn.execute(expand_macros(query)).fetchone() == (1,)


def test_the_dashboard_role_has_a_query_timeout_and_connection_cap(
    conn: psycopg.Connection[Any],
) -> None:
    # Migration 006 (ADR 0029): on the public demo VM, anonymous viewers can
    # send their own SELECT through Grafana. These settings apply at login, so
    # they're read from the catalog here rather than through SET ROLE.
    config, limit = conn.execute(
        "SELECT rolconfig, rolconnlimit FROM pg_roles WHERE rolname = 'dashboard_reader'"
    ).fetchone() or (None, None)
    assert "statement_timeout=5s" in (config or [])
    assert limit == 10
