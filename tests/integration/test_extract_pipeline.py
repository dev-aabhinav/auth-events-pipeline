"""Integration tests for M2: migrations, real extraction from Keycloak, raw landing, watermark.

Needs the stack (docker compose up -d) with some simulator traffic. Uses a
throwaway `warehouse_test` database (see conftest.py).
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.extract import events_from_pages, fetch_window
from pipeline.keycloak_client import KeycloakClient
from pipeline.raw_landing import read_pages
from pipeline.run_extract import run_extract
from pipeline.state import advance_watermark, get_watermark
from pipeline.window import ExtractWindow

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def conn(test_database: Settings) -> Iterator[psycopg.Connection[Any]]:
    with connect(test_database) as connection:
        migrate(connection)
        yield connection


@pytest.fixture(scope="module")
def client(settings: Settings) -> KeycloakClient:
    return KeycloakClient(
        settings.keycloak_url,
        settings.keycloak_realm,
        settings.pipeline_client_id,
        settings.pipeline_client_secret,
    )


@pytest.fixture(scope="module")
def closed_window(client: KeycloakClient) -> ExtractWindow:
    """A window that ended in the past (cannot grow while we test) and holds > 100 events."""
    end = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=1)
    window = ExtractWindow(end - timedelta(hours=6), end)
    count = len(
        client.get_admin(
            "events", {"dateFrom": window.start_ms, "dateTo": window.end_ms - 1, "max": -1}
        )
    )
    if count <= 100:
        pytest.skip(f"only {count} events in the last 6 hours; let the simulator run longer")
    return window


def test_migrations_apply_once_and_are_idempotent(conn: psycopg.Connection[Any]) -> None:
    assert migrate(conn) == []  # already applied by the fixture
    tables = {r[0] for r in conn.execute(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public'").fetchall()}  # fmt: skip
    assert {"schema_migrations", "pipeline_state", "raw_events"} <= tables


@pytest.mark.parametrize("page_size", [7, 100])
def test_extract_matches_a_single_unpaged_read_of_the_same_window(
    client: KeycloakClient, closed_window: ExtractWindow, page_size: int
) -> None:
    pages = fetch_window(client, "user", closed_window, page_size)
    got = [e["id"] for e in events_from_pages(pages)]
    everything = client.get_admin(
        "events",
        {"dateFrom": closed_window.start_ms, "dateTo": closed_window.end_ms - 1, "max": -1},
    )
    assert len(got) == len(set(got))
    assert set(got) == {e["id"] for e in everything}
    if page_size == 7:
        assert len(pages) > 10  # really exercised paging and tie requests


def test_run_extract_lands_raw_pages_and_replay_gives_the_same_events(
    settings: Settings,
    conn: psycopg.Connection[Any],
    client: KeycloakClient,
    closed_window: ExtractWindow,
) -> None:
    results = run_extract(
        settings,
        conn,
        client,
        "test__replay",
        closed_window.start,
        closed_window.end,
        backfill=True,
    )
    by_stream = {r.stream: r for r in results}
    for stream in ("user", "admin"):
        replayed = events_from_pages(read_pages(conn, "test__replay", stream))
        assert len(replayed) == by_stream[stream].events
    stored = conn.execute(
        "SELECT count(*), sum(event_count) FROM raw_events WHERE run_id = 'test__replay'"
    ).fetchone()
    assert stored is not None and stored[0] == sum(r.pages for r in results)


def test_rerunning_the_same_run_id_replaces_its_raw_pages(
    settings: Settings,
    conn: psycopg.Connection[Any],
    client: KeycloakClient,
    closed_window: ExtractWindow,
) -> None:
    args = (settings, conn, client, "test__retry", closed_window.start, closed_window.end)
    first = run_extract(*args, backfill=True)
    second = run_extract(*args, backfill=True)
    rows = conn.execute("SELECT count(*) FROM raw_events WHERE run_id = 'test__retry'").fetchone()
    assert rows is not None and rows[0] == sum(r.pages for r in second)
    assert [r.events for r in first] == [r.events for r in second]


def test_watermark_only_moves_forward(conn: psycopg.Connection[Any]) -> None:
    t = datetime(2026, 12, 20, 10, 45, tzinfo=UTC)
    q = timedelta(minutes=15)
    with conn.transaction():
        assert advance_watermark(conn, "user", ExtractWindow(t - q, t), "run-a") == t
        # A backfill loading an older window must not move the bookmark back.
        old = ExtractWindow(t - timedelta(days=1), t - timedelta(days=1) + q)
        assert advance_watermark(conn, "user", old, "run-b") == t
        # The next window (starting before the watermark: overlap) moves it on.
        assert advance_watermark(conn, "user", ExtractWindow(t - q, t + q), "run-c") == t + q
    assert get_watermark(conn, "user") == t + q
    assert get_watermark(conn, "admin") is None
    row = conn.execute("SELECT updated_by_run FROM pipeline_state WHERE stream = 'user'").fetchone()
    assert row == ("run-c",)  # run-b did not move it, so it is not recorded


def test_watermark_never_jumps_over_a_gap(conn: psycopg.Connection[Any]) -> None:
    """M5 bug: a backfill of a later day must not skip the unloaded time before it."""
    t = datetime(2026, 12, 21, 11, 0, tzinfo=UTC)
    with conn.transaction():
        conn.execute("DELETE FROM pipeline_state WHERE stream = 'user'")  # module shares state
        advance_watermark(conn, "user", ExtractWindow(t - timedelta(minutes=25), t), "run-a")
        later_day = ExtractWindow(
            datetime(2026, 12, 22, tzinfo=UTC), datetime(2026, 12, 23, tzinfo=UTC)
        )
        assert advance_watermark(conn, "user", later_day, "reconcile") == t
        # Starting exactly at the watermark is contiguous: it may move.
        assert (
            advance_watermark(conn, "user", ExtractWindow(t, later_day.end), "fill")
            == later_day.end
        )


def test_watermark_update_rolls_back_with_its_transaction(conn: psycopg.Connection[Any]) -> None:
    before = get_watermark(conn, "admin")
    with pytest.raises(RuntimeError), conn.transaction():
        advance_watermark(
            conn,
            "admin",
            ExtractWindow(datetime(2000, 1, 1, tzinfo=UTC), datetime(2030, 1, 1, tzinfo=UTC)),
            "run-crash",
        )
        raise RuntimeError("simulated crash before commit")
    assert get_watermark(conn, "admin") == before


def test_scheduled_run_reads_from_watermark_minus_overlap(
    settings: Settings, conn: psycopg.Connection[Any], client: KeycloakClient
) -> None:
    end = datetime.now(UTC).replace(second=0, microsecond=0)
    watermark = end - timedelta(minutes=30)  # two intervals behind
    with conn.transaction():
        conn.execute("DELETE FROM pipeline_state WHERE stream = 'admin'")
        advance_watermark(
            conn, "admin", ExtractWindow(watermark - timedelta(minutes=15), watermark), "setup"
        )
    results = run_extract(settings, conn, client, "test__window", end - timedelta(minutes=15), end)
    admin = next(r for r in results if r.stream == "admin")
    assert admin.window.start == watermark - timedelta(minutes=settings.extract_overlap_minutes)
    assert admin.window.end == end
