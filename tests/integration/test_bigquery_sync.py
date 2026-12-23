"""Integration tests for the BigQuery copy (M6): real PostgreSQL, fake BigQuery.

What is real here: the fingerprint SQL, change detection against
bigquery_sync_state, the snapshot export, the advisory lock and the schema
check against PostgreSQL's own catalogue. BigQuery is FakeBigQuery, which
replaces a partition on every load like WRITE_TRUNCATE does.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import psycopg
import pytest

from pipeline import bigquery_sync as bq
from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.partitions import ensure_partitions
from tests.unit.fakes import FakeBigQuery

pytestmark = pytest.mark.integration

TODAY = date(2026, 12, 23)
D1, D2, D3 = date(2026, 12, 20), date(2026, 12, 21), date(2026, 12, 22)


@pytest.fixture(scope="module")
def conn(test_database: Settings) -> Iterator[psycopg.Connection[Any]]:
    with connect(test_database) as connection:
        migrate(connection)
        yield connection


@pytest.fixture
def cfg(test_database: Settings) -> Settings:
    return replace(
        test_database,
        bigquery_project="demo-project-123",
        bigquery_dataset="auth_events",
        google_application_credentials="/unused.json",
    )


@pytest.fixture(autouse=True)
def empty_tables(conn: psycopg.Connection[Any]) -> Iterator[None]:
    conn.execute("TRUNCATE fact_auth_events, bigquery_sync_state")
    yield
    conn.execute("TRUNCATE fact_auth_events, bigquery_sync_state")


def insert(conn: psycopg.Connection[Any], day: date, key: str, **extra: Any) -> None:
    ensure_partitions(conn, {day})
    conn.execute(
        """INSERT INTO fact_auth_events (event_date, event_key, stream, event_time, realm,
               realm_id, event_type, category, run_id, details, username)
           VALUES (%s, %s, 'user', %s, 'demo', 'r1', 'LOGIN', 'success', 'run-1',
                   %s::jsonb, %s)""",
        (day, key, datetime.combine(day, time(10), UTC), extra.get("details", "{}"),
         extra.get("username")),
    )  # fmt: skip


def three_days(conn: psycopg.Connection[Any]) -> None:
    for day in (D1, D2, D3):
        for n in range(3):
            insert(conn, day, f"user:{day:%d}-{n}")


def sync(cfg: Settings, conn: psycopg.Connection[Any], fake: FakeBigQuery, **kw: Any) -> Any:
    return bq.sync_bigquery(cfg, conn, fake, today=TODAY, **kw)


def partition(day: date) -> str:
    return f"demo-project-123.auth_events.fact_auth_events${day:%Y%m%d}"


def test_schema_matches_the_postgres_fact_table(conn: psycopg.Connection[Any]) -> None:
    pg = {
        name: (data_type, nullable)
        for name, data_type, nullable in conn.execute(
            """SELECT column_name, data_type, is_nullable FROM information_schema.columns
                WHERE table_name = 'fact_auth_events'"""
        ).fetchall()
    }
    expected_type = {"date": "DATE", "timestamp with time zone": "TIMESTAMP",
                     "text": "STRING", "jsonb": "STRING"}  # fmt: skip
    assert set(pg) == {f.name for f in bq.SCHEMA}
    for f in bq.SCHEMA:
        data_type, nullable = pg[f.name]
        assert f.field_type == expected_type[data_type], f.name
        assert f.mode == ("NULLABLE" if nullable == "YES" else "REQUIRED"), f.name


def test_first_sync_copies_every_day_and_a_second_sync_copies_nothing(
    cfg: Settings, conn: psycopg.Connection[Any]
) -> None:
    three_days(conn)
    fake = FakeBigQuery()
    first = sync(cfg, conn, fake).summary()
    assert (first["days_copied"], first["rows_copied"]) == (3, 9)
    assert sorted(fake.partitions) == [partition(D1), partition(D2), partition(D3)]
    second = sync(cfg, conn, fake).summary()
    assert second["days_copied"] == 0  # nothing changed: no load jobs at all
    assert len(fake.loads) == 3
    state = conn.execute("SELECT count(*), sum(row_count) FROM bigquery_sync_state").fetchone()
    assert state == (3, 9)


def test_only_changed_days_are_copied_again(cfg: Settings, conn: psycopg.Connection[Any]) -> None:
    three_days(conn)
    fake = FakeBigQuery()
    sync(cfg, conn, fake)
    insert(conn, D2, "user:late")  # a late event for D2
    conn.execute(  # a real change to a D3 row (the load sets updated_at = now())
        "UPDATE fact_auth_events SET username = 'u', updated_at = now() "
        "WHERE event_key = 'user:22-0'"
    )
    result = sync(cfg, conn, fake).summary()
    assert [d["day"] for d in result["days"]] == [D2.isoformat(), D3.isoformat()]
    assert len(fake.partitions[partition(D2)]) == 4  # replaced, not appended
    assert len(fake.partitions[partition(D3)]) == 3


def test_partition_holds_exactly_the_postgres_rows(
    cfg: Settings, conn: psycopg.Connection[Any]
) -> None:
    insert(conn, D3, "user:b", details='{"z": 1, "a": "x"}', username="Zoë")
    insert(conn, D3, "user:a")
    fake = FakeBigQuery()
    sync(cfg, conn, fake)
    rows = fake.partitions[partition(D3)]
    assert [r["event_key"] for r in rows] == ["user:a", "user:b"]  # key order
    assert rows[1]["details"] == '{"a":"x","z":1}'
    assert rows[1]["username"] == "Zoë"
    assert rows[1]["event_time"] == "2026-12-22 10:00:00.000000"
    assert set(rows[0]) == set(bq.EXPORT_COLUMNS)


def test_a_failed_load_is_retried_by_the_next_sync(
    cfg: Settings, conn: psycopg.Connection[Any]
) -> None:
    three_days(conn)
    fake = FakeBigQuery()
    fake.fail_days = {f"{D2:%Y%m%d}"}
    with pytest.raises(RuntimeError, match="failed"):
        sync(cfg, conn, fake)
    recorded = conn.execute("SELECT event_date FROM bigquery_sync_state").fetchall()
    assert recorded == [(D1,)]  # D1 done; D2 failed; D3 not reached
    fake.fail_days = set()
    result = sync(cfg, conn, fake).summary()
    assert [d["day"] for d in result["days"]] == [D2.isoformat(), D3.isoformat()]


def test_explicit_days_are_copied_even_if_unchanged_and_empty_days_skipped(
    cfg: Settings, conn: psycopg.Connection[Any]
) -> None:
    three_days(conn)
    fake = FakeBigQuery()
    sync(cfg, conn, fake)
    empty_day = D3 + timedelta(days=1)
    result = sync(cfg, conn, fake, days=[D2, empty_day, D2]).summary()
    assert [d["day"] for d in result["days"]] == [D2.isoformat()]  # once; empty day skipped
    assert partition(empty_day) not in fake.partitions


def test_days_older_than_the_lookback_are_left_alone(
    cfg: Settings, conn: psycopg.Connection[Any]
) -> None:
    old = TODAY - timedelta(days=31)
    insert(conn, old, "user:old")
    insert(conn, D3, "user:new")
    fake = FakeBigQuery()
    result = sync(cfg, conn, fake).summary()  # lookback 30 days
    assert [d["day"] for d in result["days"]] == [D3.isoformat()]
    # ... but can still be copied on request.
    assert sync(cfg, conn, fake, days=[old]).summary()["days_copied"] == 1


def test_a_new_target_table_starts_from_zero(cfg: Settings, conn: psycopg.Connection[Any]) -> None:
    three_days(conn)
    fake = FakeBigQuery()
    sync(cfg, conn, fake)
    other = replace(cfg, bigquery_dataset="auth_events_v2")
    assert sync(other, conn, fake).summary()["days_copied"] == 3


def test_only_one_sync_at_a_time(
    cfg: Settings, conn: psycopg.Connection[Any], test_database: Settings
) -> None:
    insert(conn, D3, "user:a")
    held: list[int] = []

    def lock_count(_: str) -> None:
        with connect(test_database) as other:
            row = other.execute(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = %s "
                "AND granted",
                (bq.SYNC_LOCK_ID,),
            ).fetchone()
            held.append(row[0] if row else 0)

    fake = FakeBigQuery()
    fake.on_load = lock_count
    fake.fail_days = {f"{D3:%Y%m%d}"}
    with pytest.raises(RuntimeError):
        sync(cfg, conn, fake)
    assert held == [1]  # held while BigQuery was loading
    lock_count("after")
    assert held == [1, 0]  # released even though the load failed


def test_compare_daily_counts_reports_mismatches(
    cfg: Settings, conn: psycopg.Connection[Any]
) -> None:
    three_days(conn)
    fake = FakeBigQuery()
    fake.query_rows = [{"event_date": D1, "row_count": 3}, {"event_date": D2, "row_count": 2}]
    rows = bq.compare_daily_counts(cfg, conn, fake, D1, D3)
    assert rows == [
        {"day": "2026-12-20", "postgres": 3, "bigquery": 3, "match": True},
        {"day": "2026-12-21", "postgres": 3, "bigquery": 2, "match": False},
        {"day": "2026-12-22", "postgres": 3, "bigquery": 0, "match": False},
    ]
    query, job_config = fake.queries[0]
    assert "demo-project-123.auth_events.fact_auth_events" in query
    assert job_config.maximum_bytes_billed == cfg.bigquery_max_bytes_billed
    params = {p.name: p.value for p in job_config.query_parameters}
    assert params == {"start_date": D1, "end_date": D3}
