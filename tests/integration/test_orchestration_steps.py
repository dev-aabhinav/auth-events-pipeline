"""Integration tests for M5: the Airflow task bodies and the daily maintenance.

The DAG tasks call `extract_step` and `load_step`; these tests call them the
same way (with FakeKeycloak serving known events), in the order and with the
failures Airflow produces: retries of one task, a load that fails for good,
and a re-run of a finished run. Each test starts from empty tables.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.maintenance import (
    HealthCheckError,
    apply_retention,
    check_health,
    health_problems,
)
from pipeline.orchestration import extract_step, load_step
from pipeline.partitions import PARENT
from pipeline.runs import resume_run
from pipeline.state import advance_watermark, get_watermark
from pipeline.window import ExtractWindow, to_epoch_ms
from tests.unit import events as ev
from tests.unit.fakes import FakeKeycloakWithUsers

pytestmark = pytest.mark.integration

TABLES = "fact_auth_events, pipeline_state, pipeline_runs, raw_events, quarantine_events"
START, END = datetime(2026, 12, 20, 10, 30, tzinfo=UTC), datetime(2026, 12, 20, 10, 45, tzinfo=UTC)


@pytest.fixture(scope="module")
def conn(test_database: Settings) -> Iterator[psycopg.Connection[Any]]:
    with connect(test_database) as connection:
        migrate(connection)
        yield connection


@pytest.fixture(autouse=True)
def empty_tables(conn: psycopg.Connection[Any]) -> Iterator[None]:
    conn.execute(f"TRUNCATE {TABLES}")
    yield
    conn.execute(f"TRUNCATE {TABLES}")


def at(when: datetime, n: int, make: Any = ev.login) -> dict[str, Any]:
    event: dict[str, Any] = make(n)
    event["time"] = to_epoch_ms(when) + n
    return event


def api() -> FakeKeycloakWithUsers:
    return FakeKeycloakWithUsers(
        [at(START + timedelta(minutes=5), n) for n in range(4)],
        [at(START + timedelta(minutes=6), 9, ev.admin_event)],
    )


class UsersDown(FakeKeycloakWithUsers):
    def list_users(self, page_size: int = 100) -> list[dict[str, Any]]:
        raise ConnectionError("keycloak restarting")


def run_row(conn: psycopg.Connection[Any], run_id: str) -> tuple[Any, ...]:
    row = conn.execute(
        """SELECT status, attempt, events_extracted, rows_inserted, rows_unchanged, error
             FROM pipeline_runs WHERE run_id = %s""",
        (run_id,),
    ).fetchone()
    assert row is not None
    return tuple(row)


def facts(conn: psycopg.Connection[Any]) -> int:
    row = conn.execute("SELECT count(*) FROM fact_auth_events").fetchone()
    assert row is not None
    return int(row[0])


def test_extract_then_load_like_airflow(conn: psycopg.Connection[Any], settings: Settings) -> None:
    summary = extract_step(settings, conn, api(), "run-1", START, END, backfill=False)
    assert summary["events_extracted"] == 5
    assert summary["streams"] == {"user": 4, "admin": 1}
    assert summary["attempt"] == 1
    assert run_row(conn, "run-1")[0] == "running"  # extract alone does not finish a run

    metrics = load_step(settings, conn, api(), "run-1", summary)
    assert (metrics["rows_inserted"], metrics["rows_unchanged"]) == (5, 0)
    assert set(metrics["step_seconds"]) == {"extract", "user_lookup", "transform", "load"}
    assert run_row(conn, "run-1") == ("success", 1, 5, 5, 0, None)
    assert get_watermark(conn, "user") == END


def test_load_failure_marks_run_failed_and_its_retry_succeeds(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    summary = extract_step(settings, conn, api(), "run-2", START, END, backfill=False)
    with pytest.raises(ConnectionError):
        load_step(settings, conn, UsersDown(), "run-2", summary)
    status, attempt, *_, error = run_row(conn, "run-2")
    assert (status, attempt, error) == ("failed", 1, "ConnectionError: keycloak restarting")
    assert facts(conn) == 0 and get_watermark(conn, "user") is None  # nothing half-loaded

    # Airflow retries only the load task: same raw pages, attempt unchanged.
    load_step(settings, conn, api(), "run-2", summary)
    assert run_row(conn, "run-2") == ("success", 1, 5, 5, 0, None)


def test_rerunning_a_finished_run_changes_nothing(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    # "Clear" in the Airflow UI re-runs both tasks of a run that already succeeded.
    for _ in range(2):
        summary = extract_step(settings, conn, api(), "run-3", START, END, backfill=False)
        load_step(settings, conn, api(), "run-3", summary)
    assert run_row(conn, "run-3") == ("success", 2, 5, 0, 5, None)
    assert facts(conn) == 5


def test_extract_failure_is_recorded(conn: psycopg.Connection[Any], settings: Settings) -> None:
    class EventsDown(FakeKeycloakWithUsers):
        def get_admin(self, resource: str, params: Any) -> Any:
            raise TimeoutError("read timed out")

    with pytest.raises(TimeoutError):
        extract_step(settings, conn, EventsDown(), "run-4", START, END, backfill=False)
    assert run_row(conn, "run-4")[0::5] == ("failed", "TimeoutError: read timed out")


def test_load_without_extract_is_refused(conn: psycopg.Connection[Any]) -> None:
    with pytest.raises(LookupError, match="extract must run first"):
        resume_run(conn, "never-extracted")


def test_backfill_step_does_not_jump_the_watermark_over_a_gap(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    # The M5 bug, end to end: the watermark is at 10:45, a backfill loads a
    # later day; the 10:45-onwards gap must stay visible to the next run.
    summary = extract_step(settings, conn, api(), "run-5", START, END, backfill=False)
    load_step(settings, conn, api(), "run-5", summary)
    later_start, later_end = END + timedelta(days=1), END + timedelta(days=1, minutes=15)
    summary = extract_step(settings, conn, api(), "bf", later_start, later_end, backfill=True)
    metrics = load_step(settings, conn, api(), "bf", summary)
    assert metrics["watermarks"] == {"admin": END.isoformat(), "user": END.isoformat()}


NOW = datetime(2026, 12, 23, 1, 0, tzinfo=UTC)


def test_health_reports_missing_and_stale_watermarks_and_default_rows(
    conn: psycopg.Connection[Any],
) -> None:
    assert health_problems(conn, NOW) == [
        "user stream: no watermark yet (no run has loaded)",
        "admin stream: no watermark yet (no run has loaded)",
    ]
    with conn.transaction():
        fresh = NOW - timedelta(minutes=20)
        advance_watermark(conn, "user", ExtractWindow(fresh - timedelta(minutes=15), fresh), "r")
        stale = NOW - timedelta(hours=2)
        advance_watermark(conn, "admin", ExtractWindow(stale - timedelta(minutes=15), stale), "r")
    problems = health_problems(conn, NOW)
    assert problems == [
        f"admin stream: watermark {stale.isoformat()} is 120 min behind (limit 60 min)"
    ]

    # A row in the default partition (inserted by hand: the load never does this).
    conn.execute(
        f"""INSERT INTO {PARENT}_default (event_key, stream, event_id, event_time, event_date,
                realm, realm_id, event_type, category, run_id)
            VALUES ('user:x', 'user', 'x', '2031-01-01 00:00+00', '2031-01-01',
                    'demo', 'r', 'LOGIN', 'success', 'manual')"""
    )
    with pytest.raises(HealthCheckError, match="1 rows in fact_auth_events_default"):
        check_health(conn, NOW)


def test_health_passes_when_everything_is_fresh(conn: psycopg.Connection[Any]) -> None:
    with conn.transaction():
        for stream in ("user", "admin"):
            advance_watermark(conn, stream, ExtractWindow(NOW - timedelta(minutes=30), NOW), "r")
    check_health(conn, NOW)  # does not raise


def test_retention_deletes_only_expired_raw_pages_and_quarantine(
    conn: psycopg.Connection[Any],
) -> None:
    window = ExtractWindow(START, END)
    for run_id, age_days in (("old", 31), ("recent", 29)):
        fetched = NOW - timedelta(days=age_days)
        conn.execute(
            """INSERT INTO raw_events (run_id, stream, window_start, window_end, page_kind,
                   page_number, request_params, event_count, payload, fetched_at)
               VALUES (%s, 'user', %s, %s, 'page', 0, '{}', 0, '[]', %s)""",
            (run_id, window.start, window.end, fetched),
        )
        conn.execute(
            """INSERT INTO quarantine_events (run_id, stream, event_key, rule_ids, event,
                   quarantined_at)
               VALUES (%s, 'user', 'user:q', ARRAY['missing_time'], '{}', %s)""",
            (run_id, fetched),
        )
    result = apply_retention(conn, NOW)
    assert (result.raw_events_deleted, result.quarantine_events_deleted) == (1, 1)
    left = conn.execute(
        "SELECT (SELECT array_agg(run_id) FROM raw_events),"
        " (SELECT array_agg(run_id) FROM quarantine_events)"
    ).fetchone()
    assert left == (["recent"], ["recent"])
    assert apply_retention(conn, NOW) == type(result)(0, 0)  # idempotent
