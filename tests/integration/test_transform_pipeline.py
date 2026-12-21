"""Integration tests for M3: transform + validation on real and injected raw data.

Real data: extract the last two hours from the running Keycloak, transform it,
and expect zero quarantined rows (Keycloak itself never sends bad events).
Bad data: Keycloak stamps events itself, so broken or late events can't be
produced through its API. They are injected at the raw-landing stage
instead, exactly where a corrupted response would sit (ADR 0016).
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.extract import Page
from pipeline.keycloak_client import KeycloakClient
from pipeline.raw_landing import land_pages
from pipeline.run_extract import run_extract
from pipeline.run_transform import run_transform, user_lookup
from pipeline.window import ExtractWindow, to_epoch_ms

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
def users(client: KeycloakClient) -> dict[str, str]:
    return user_lookup(client.list_users())


def quarantine_rows(conn: psycopg.Connection[Any], run_id: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        """SELECT event_key, rule_ids, event FROM quarantine_events
            WHERE run_id = %s ORDER BY event_key""",
        (run_id,),
    ).fetchall()


def test_migration_002_creates_quarantine_table(conn: psycopg.Connection[Any]) -> None:
    applied = {r[0] for r in conn.execute("SELECT version FROM schema_migrations").fetchall()}
    assert "002_quarantine.sql" in applied
    # A quarantined row must always say why.
    with pytest.raises(psycopg.errors.CheckViolation), conn.transaction():
        conn.execute(
            """INSERT INTO quarantine_events (run_id, stream, event_key, rule_ids, event)
               VALUES ('r', 'user', 'k', '{}', '{}')"""
        )


def test_real_keycloak_events_transform_without_quarantine(
    conn: psycopg.Connection[Any], client: KeycloakClient, settings: Settings,
    users: dict[str, str],
) -> None:  # fmt: skip
    end = datetime.now(UTC).replace(second=0, microsecond=0)
    run_id = "m3-real"
    extracted = run_extract(
        settings, conn, client, run_id, end - timedelta(hours=2), end, backfill=True
    )
    result = run_transform(settings, conn, run_id, users)

    total = sum(s.events for s in extracted)
    assert total > 0, "no events in the last two hours; is the simulator running?"
    assert len(result.rows) == total
    assert all(s.quarantined == 0 for s in result.streams), [s.rule_counts for s in result.streams]
    assert quarantine_rows(conn, run_id) == []
    assert result.rows["event_key"].is_unique
    assert result.rows["ip_hash"].notna().all()
    # Every event with a user id that still exists gets its username.
    known = result.rows["user_id"].isin(set(users))
    assert result.rows.loc[known, "username"].notna().all()
    # No raw IP from the simulator's documentation ranges survives the transform.
    text = result.rows.astype(str).to_string()
    assert "203.0.113." not in text and "192.0.2." not in text


def _good(n: int, base_ms: int) -> dict[str, Any]:
    return {
        "id": f"00000000-0000-4000-8000-{n:012d}",
        "time": base_ms + n,
        "type": "LOGIN_ERROR",
        "realmId": "2e4c9410-e362-48d4-82d4-261c8097c828",
        "clientId": "mess-app",
        "userId": "ded41dba-7193-44ef-a58a-c0be54e338b3",
        "ipAddress": "203.0.113.9",
        "error": "invalid_user_credentials",
        "details": {"username": "rohan.menon24"},
    }


def _land_injected(conn: psycopg.Connection[Any], run_id: str) -> ExtractWindow:
    window = ExtractWindow(
        datetime(2026, 12, 20, 10, 20, tzinfo=UTC), datetime(2026, 12, 20, 10, 45, tzinfo=UTC)
    )
    base = to_epoch_ms(datetime(2026, 12, 20, 10, 30, tzinfo=UTC))
    late = {**_good(3, base), "time": window.start_ms - 60_000}  # a minute before the window
    bad_ip = {**_good(4, base), "ipAddress": "not-an-ip"}
    unknown = {**_good(5, base), "type": "IMPERSONATE"}
    page = Page(
        "user", "page", 0, {"injected": True}, [_good(1, base), _good(2, base), late, bad_ip,
                                                 unknown],
        fetched_at=datetime(2026, 12, 20, 10, 46, tzinfo=UTC),
    )  # fmt: skip
    with conn.transaction():
        land_pages(conn, run_id, window, [page])
    return window


def test_injected_bad_events_go_to_quarantine_with_reasons(
    conn: psycopg.Connection[Any], settings: Settings, users: dict[str, str]
) -> None:
    run_id = "m3-injected"
    _land_injected(conn, run_id)
    result = run_transform(settings, conn, run_id, users)

    assert len(result.rows) == 2  # the two good events
    (user,) = result.streams
    assert (user.events, user.valid, user.quarantined) == (5, 2, 3)
    assert user.rule_counts == {"invalid_ip": 1, "time_outside_window": 1,
                                "unknown_event_type": 1}  # fmt: skip
    rows = quarantine_rows(conn, run_id)
    reasons = {key: rule_ids for key, rule_ids, _ in rows}
    assert reasons == {
        "user:00000000-0000-4000-8000-000000000003": ["time_outside_window"],
        "user:00000000-0000-4000-8000-000000000004": ["invalid_ip"],
        "user:00000000-0000-4000-8000-000000000005": ["unknown_event_type"],
    }
    # The quarantined event is stored exactly as it arrived, raw IP included.
    stored_bad_ip = next(event for key, _, event in rows if key.endswith("000000000004"))
    assert stored_bad_ip["ipAddress"] == "not-an-ip"


def test_rerunning_a_transform_replaces_its_quarantine(
    conn: psycopg.Connection[Any], settings: Settings, users: dict[str, str]
) -> None:
    run_id = "m3-rerun"
    _land_injected(conn, run_id)
    run_transform(settings, conn, run_id, users)
    first = quarantine_rows(conn, run_id)
    run_transform(settings, conn, run_id, users)
    assert quarantine_rows(conn, run_id) == first
    assert len(first) == 3


def test_a_run_that_landed_nothing_transforms_to_nothing(
    conn: psycopg.Connection[Any], settings: Settings, users: dict[str, str]
) -> None:
    result = run_transform(settings, conn, "m3-never-ran", users)
    assert result.rows.empty and result.streams == []
