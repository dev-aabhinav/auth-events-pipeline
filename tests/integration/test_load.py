"""Integration tests for M4: idempotent load, partitions, watermark atomicity, crashes, runs.

Most tests use small synthetic events landed straight into raw_events (or
served by FakeKeycloak), so every count is known exactly; the last test runs
the real pipeline against the running Keycloak. Each test starts from empty
tables in the throwaway `warehouse_test` database.
"""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.extract import Page
from pipeline.keycloak_client import KeycloakClient
from pipeline.load import CHECKPOINTS
from pipeline.raw_landing import land_pages, read_pages
from pipeline.run_extract import run_extract
from pipeline.run_pipeline import NothingLandedError, run_load, run_pipeline
from pipeline.state import get_watermark
from pipeline.window import ExtractWindow, to_epoch_ms
from tests.unit import events as ev
from tests.unit.fakes import FakeKeycloak

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
TABLES = "fact_auth_events, pipeline_state, pipeline_runs, raw_events, quarantine_events"


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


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


class FakeKeycloakWithUsers(FakeKeycloak):
    def list_users(self, page_size: int = 100) -> list[dict[str, Any]]:
        return [{"id": i, "username": n} for i, n in ev.USERS.items()]


def at(when: datetime, n: int, make: Any = ev.login) -> dict[str, Any]:
    """A valid event `n` with its time set to `when` (+ n ms)."""
    event: dict[str, Any] = make(n)
    event["time"] = to_epoch_ms(when) + n
    return event


def land(
    conn: psycopg.Connection[Any],
    run_id: str,
    window: ExtractWindow,
    user: list[dict[str, Any]],
    admin: list[dict[str, Any]] | None = None,
) -> None:
    """Land one page per stream for a run, as the extract would have."""
    fetched = window.end + timedelta(seconds=30)
    with conn.transaction():
        land_pages(conn, run_id, window, [Page("user", "page", 0, {}, user, fetched)])
        land_pages(conn, run_id, window, [Page("admin", "page", 0, {}, admin or [], fetched)])


def fact(conn: psycopg.Connection[Any]) -> list[tuple[Any, ...]]:
    return conn.execute(
        """SELECT event_key, event_date, tableoid::regclass::text, username, run_id,
                  loaded_at, updated_at
             FROM fact_auth_events ORDER BY event_key"""
    ).fetchall()


W1 = ExtractWindow(utc(2026, 12, 20, 10, 20), utc(2026, 12, 20, 10, 45))
W2 = ExtractWindow(utc(2026, 12, 20, 10, 35), utc(2026, 12, 20, 11, 0))  # overlaps W1


def test_rows_go_to_their_day_partition_and_watermarks_move(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    window = ExtractWindow(utc(2026, 12, 19, 23, 50), utc(2026, 12, 20, 0, 20))
    land(
        conn,
        "r1",
        window,
        [at(utc(2026, 12, 19, 23, 55), 1), at(utc(2026, 12, 20, 0, 5), 2)],
        [at(utc(2026, 12, 20, 0, 10), 3, ev.admin_event)],
    )
    result = run_load(settings, conn, "r1", ev.USERS)

    assert (result.counts.inserted, result.counts.updated, result.counts.unchanged) == (3, 0, 0)
    placed = {(key[-1:], day, part) for key, day, part, *_ in fact(conn)}
    assert placed == {
        ("1", date(2026, 12, 19), "fact_auth_events_p20261219"),
        ("2", date(2026, 12, 20), "fact_auth_events_p20261220"),
        ("3", date(2026, 12, 20), "fact_auth_events_p20261220"),
    }
    default_rows = conn.execute("SELECT count(*) FROM fact_auth_events_default").fetchone()
    assert default_rows == (0,)
    assert get_watermark(conn, "user") == window.end
    assert get_watermark(conn, "admin") == window.end


def test_loading_the_same_run_twice_changes_nothing(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    land(conn, "r1", W1, [at(utc(2026, 12, 20, 10, 30), n) for n in range(5)])
    run_load(settings, conn, "r1", ev.USERS)
    before = fact(conn)
    again = run_load(settings, conn, "r1", ev.USERS)
    assert (again.counts.inserted, again.counts.updated, again.counts.unchanged) == (0, 0, 5)
    assert fact(conn) == before  # not even updated_at moved: no row was rewritten


def test_overlapping_runs_never_duplicate_an_event(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    e1, e2 = at(utc(2026, 12, 20, 10, 30), 1), at(utc(2026, 12, 20, 10, 40), 2)
    e3 = at(utc(2026, 12, 20, 10, 50), 3)
    land(conn, "r1", W1, [e1, e2])
    land(conn, "r2", W2, [e2, e3])  # e2 is re-read in r2's overlap
    run_load(settings, conn, "r1", ev.USERS)
    second = run_load(settings, conn, "r2", ev.USERS)
    assert (second.counts.inserted, second.counts.unchanged) == (1, 1)
    assert len(fact(conn)) == 3


def test_a_late_event_found_in_the_overlap_is_loaded_into_its_own_day(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    # r1 covered [23:50, 00:05) but the 23:58 event wasn't visible yet (Keycloak
    # commits late, ADR 0015). r2's window starts 10 minutes earlier and finds it.
    r1 = ExtractWindow(utc(2026, 12, 19, 23, 50), utc(2026, 12, 20, 0, 5))
    r2 = ExtractWindow(utc(2026, 12, 19, 23, 55), utc(2026, 12, 20, 0, 20))
    late = at(utc(2026, 12, 19, 23, 58), 7)
    land(conn, "r1", r1, [at(utc(2026, 12, 20, 0, 1), 1)])
    land(conn, "r2", r2, [at(utc(2026, 12, 20, 0, 1), 1), late])
    run_load(settings, conn, "r1", ev.USERS)
    second = run_load(settings, conn, "r2", ev.USERS)
    assert (second.counts.inserted, second.counts.unchanged) == (1, 1)
    row = next(r for r in fact(conn) if r[0].endswith("7"))
    assert row[1:3] == (date(2026, 12, 19), "fact_auth_events_p20261219")


def test_changed_content_is_updated_and_counted(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    land(conn, "r1", W1, [at(utc(2026, 12, 20, 10, 30), 1)])
    land(conn, "r2", W2, [at(utc(2026, 12, 20, 10, 30), 1)])
    run_load(settings, conn, "r1", ev.USERS)
    (_, _, _, name1, run1, loaded1, updated1) = fact(conn)[0]
    renamed = {**ev.USERS, ev.USER_ID: "rohan.renamed"}
    # r2's window starts after the event, but the event is in r2's raw pages: the
    # transform keeps it only if it's inside the window, so widen r2 for this test.
    conn.execute("UPDATE raw_events SET window_start = %s WHERE run_id = 'r2'", (W1.start,))
    second = run_load(settings, conn, "r2", renamed)
    assert (second.counts.inserted, second.counts.updated, second.counts.unchanged) == (0, 1, 0)
    (_, _, _, name2, run2, loaded2, updated2) = fact(conn)[0]
    assert (name1, run1, name2, run2) == ("rohan.menon24", "r1", "rohan.renamed", "r2")
    assert loaded2 == loaded1 and updated2 > updated1  # first-load time kept


def test_a_username_is_not_erased_when_the_user_disappears(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    land(conn, "r1", W1, [at(utc(2026, 12, 20, 10, 30), 1)])
    run_load(settings, conn, "r1", ev.USERS)
    again = run_load(settings, conn, "r1", users={})  # user deleted since
    assert again.counts.unchanged == 1
    assert fact(conn)[0][3] == "rohan.menon24"


def test_a_backfill_never_moves_the_watermark_back(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    old = ExtractWindow(utc(2026, 12, 18, 9, 0), utc(2026, 12, 18, 9, 15))
    land(conn, "new", W1, [at(utc(2026, 12, 20, 10, 30), 1)])
    land(conn, "backfill", old, [at(utc(2026, 12, 18, 9, 5), 2)])
    run_load(settings, conn, "new", ev.USERS)
    result = run_load(settings, conn, "backfill", ev.USERS)
    assert result.counts.inserted == 1
    assert get_watermark(conn, "user") == W1.end


def test_loading_a_run_that_landed_nothing_is_an_error(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    with pytest.raises(NothingLandedError):
        run_load(settings, conn, "never-extracted", ev.USERS)


def test_quarantined_events_are_not_loaded_but_the_watermark_still_moves(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    bad = at(utc(2026, 12, 20, 10, 31), 2)
    bad["ipAddress"] = "not-an-ip"
    land(conn, "r1", W1, [at(utc(2026, 12, 20, 10, 30), 1), bad])
    result = run_load(settings, conn, "r1", ev.USERS)
    assert (result.counts.inserted, result.quarantined) == (1, 1)
    # The bad event is safe in quarantine for replay; it must not block progress.
    assert get_watermark(conn, "user") == W1.end


def test_event_date_must_match_event_time(conn: psycopg.Connection[Any]) -> None:
    with pytest.raises(psycopg.errors.CheckViolation), conn.transaction():
        conn.execute(
            """INSERT INTO fact_auth_events (event_date, event_key, stream, event_time, realm,
                   realm_id, event_type, category, run_id)
               VALUES ('2026-12-21', 'user:x', 'user', '2026-12-20T23:00:00Z', 'demo',
                   'r', 'LOGIN', 'success', 'r')"""
        )


# ---- crashes ---------------------------------------------------------------------


class InjectedCrash(Exception):
    pass


@pytest.mark.parametrize("checkpoint", CHECKPOINTS)
def test_a_crash_at_any_step_keeps_nothing_and_a_rerun_completes(
    conn: psycopg.Connection[Any], settings: Settings, checkpoint: str
) -> None:
    events = [at(utc(2026, 12, 20, 10, 30), n) for n in range(4)]
    land(conn, "r1", W1, events)

    def crash(point: str) -> None:
        if point == checkpoint:
            raise InjectedCrash(point)

    with pytest.raises(InjectedCrash):
        run_load(settings, conn, "r1", ev.USERS, fault=crash)
    assert fact(conn) == []
    assert get_watermark(conn, "user") is None  # the bookmark didn't move either
    assert conn.execute("SELECT to_regclass('stage_fact_auth_events')").fetchone() == (None,)

    rerun = run_load(settings, conn, "r1", ev.USERS)
    assert rerun.counts.inserted == 4 and len(fact(conn)) == 4
    assert get_watermark(conn, "user") == W1.end


@pytest.mark.parametrize("checkpoint", ["upserted", "watermark_moved"])
def test_a_killed_process_mid_load_keeps_nothing(
    conn: psycopg.Connection[Any], settings: Settings, env: dict[str, str], checkpoint: str
) -> None:
    land(conn, "r1", W1, [at(utc(2026, 12, 20, 10, 30), n) for n in range(4)])
    child_env = {
        **env,
        "KEYCLOAK_URL": settings.keycloak_url,
        "WAREHOUSE_HOST": settings.warehouse_host,
        "WAREHOUSE_PORT": str(settings.warehouse_port),
    }
    child = subprocess.run(
        [sys.executable, "-m", "tests.integration.crash_child", settings.warehouse_db, "r1",
         checkpoint],
        cwd=ROOT, env=child_env, capture_output=True, text=True, timeout=60,
    )  # fmt: skip
    assert child.returncode == 9, child.stderr  # died exactly at the checkpoint
    assert fact(conn) == []
    assert get_watermark(conn, "user") is None
    assert run_load(settings, conn, "r1", ev.USERS).counts.inserted == 4


def test_raw_pages_of_a_finished_stream_survive_a_later_failure(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    # Regression test (M4): before connections were autocommit, the user
    # stream's "committed" raw pages were only a savepoint and were lost when
    # the admin stream failed afterwards.
    class AdminDown(FakeKeycloak):
        def get_admin(self, resource: str, params: Any) -> Any:
            if resource == "admin-events":
                raise ConnectionError("admin events unavailable")
            return super().get_admin(resource, params)

    api = AdminDown([at(utc(2026, 12, 20, 10, 30), 1)])
    with pytest.raises(ConnectionError):
        run_extract(settings, conn, api, "r1", utc(2026, 12, 20, 10, 30), W1.end, backfill=True)
    with connect(settings) as other:  # a second session sees only committed data
        assert len(read_pages(other, "r1", "user")) == 1


# ---- whole runs ------------------------------------------------------------------


def runs(conn: psycopg.Connection[Any]) -> list[tuple[Any, ...]]:
    return conn.execute(
        """SELECT run_id, status, attempt, events_extracted, rows_inserted, rows_updated,
                  rows_unchanged, rows_quarantined, error
             FROM pipeline_runs ORDER BY run_id"""
    ).fetchall()


def test_run_pipeline_records_failures_retries_and_success(
    conn: psycopg.Connection[Any], settings: Settings
) -> None:
    api = FakeKeycloakWithUsers(
        [at(utc(2026, 12, 20, 10, 40), n) for n in range(3)],  # inside the next overlap
        [at(utc(2026, 12, 20, 10, 41), 9, ev.admin_event)],
    )
    start, end = utc(2026, 12, 20, 10, 30), utc(2026, 12, 20, 10, 45)

    def crash(point: str) -> None:
        if point == "upserted":
            raise InjectedCrash("boom")

    with pytest.raises(InjectedCrash):
        run_pipeline(settings, conn, api, "run-a", start, end, fault=crash)
    assert runs(conn) == [("run-a", "failed", 1, None, None, None, None, None,
                           "InjectedCrash: boom")]  # fmt: skip

    result = run_pipeline(settings, conn, api, "run-a", start, end)  # the retry
    assert result.attempt == 2
    assert runs(conn) == [("run-a", "success", 2, 4, 4, 0, 0, 0, None)]
    steps = conn.execute("SELECT step_seconds, watermarks FROM pipeline_runs").fetchone()
    assert steps is not None
    assert set(steps[0]) == {"extract", "transform", "load"}
    assert set(steps[1]) == {"user", "admin"}

    # The next interval re-reads its overlap: nothing duplicated, all counted.
    later = run_pipeline(settings, conn, api, "run-b", end, end + timedelta(minutes=15))
    assert later.metrics()["rows_unchanged"] == 4
    assert later.metrics()["rows_inserted"] == 0


def test_real_keycloak_end_to_end(conn: psycopg.Connection[Any], settings: Settings) -> None:
    client = KeycloakClient(
        settings.keycloak_url,
        settings.keycloak_realm,
        settings.pipeline_client_id,
        settings.pipeline_client_secret,
    )
    end = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=1)
    first = run_pipeline(settings, conn, client, "real-1", end - timedelta(minutes=30), end)
    m = first.metrics()
    assert m["events_extracted"] > 0, "no events in the last 30 minutes; is the simulator up?"
    assert m["rows_inserted"] + m["rows_quarantined"] == m["events_extracted"]
    again = run_pipeline(settings, conn, client, "real-2", end - timedelta(minutes=30), end)
    assert again.metrics()["rows_inserted"] == 0  # same closed window: all already loaded
    total = conn.execute("SELECT count(*) FROM fact_auth_events").fetchone()
    assert total == (m["rows_inserted"],)
