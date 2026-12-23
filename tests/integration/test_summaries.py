"""Integration tests for M7: summaries, suspicious activity, the dashboard role.

Fact rows are inserted directly (no Keycloak needed), at known times, so every
expected number can be worked out by hand. Each test starts from empty tables.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any

import psycopg
import pytest

from pipeline import summaries as su
from pipeline.config import Settings
from pipeline.db import connect, migrate, set_dashboard_password
from pipeline.partitions import ensure_partitions
from pipeline.transform import category

pytestmark = pytest.mark.integration

DAY = date(2026, 12, 22)
T0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
SUMMARY_TABLES = ", ".join(su.TABLES)
_keys = itertools.count()


@pytest.fixture(scope="module")
def conn(test_database: Settings) -> Iterator[psycopg.Connection[Any]]:
    with connect(test_database) as connection:
        migrate(connection)
        yield connection


@pytest.fixture(autouse=True)
def empty_tables(conn: psycopg.Connection[Any]) -> Iterator[None]:
    conn.execute(f"TRUNCATE fact_auth_events, {SUMMARY_TABLES}")
    yield
    conn.execute(f"TRUNCATE fact_auth_events, {SUMMARY_TABLES}")
    conn.execute("RESET TIME ZONE")


def add(
    conn: psycopg.Connection[Any],
    when: datetime,
    event_type: str = "LOGIN",
    user: str | None = "u1",
    ip: str | None = "ip-a",
    error: str | None = None,
    attempt_hash: str | None = None,
    details: str = "{}",
) -> None:
    day = when.astimezone(UTC).date()
    ensure_partitions(conn, {day})
    conn.execute(
        """INSERT INTO fact_auth_events (event_date, event_key, stream, event_time, realm,
               realm_id, event_type, category, user_id, username, username_attempt_hash,
               ip_hash, error, details, run_id)
           VALUES (%s, %s, %s, %s, 'demo', 'r1', %s, %s, %s, %s, %s, %s, %s, %s::jsonb, 'run')""",
        (day, f"k{next(_keys)}", "admin" if event_type.startswith("ADMIN_") else "user", when,
         event_type, category(event_type), user, f"name-{user}" if user else None,
         attempt_hash, ip, error, details),
    )  # fmt: skip


def fail(conn: psycopg.Connection[Any], when: datetime, user: str = "u1", ip: str = "ip-a") -> None:
    add(conn, when, "LOGIN_ERROR", user=user, ip=ip, error="invalid_user_credentials")


def rebuild(conn: psycopg.Connection[Any], first: date = DAY, last: date = DAY) -> dict[str, int]:
    return su.rebuild_summaries(conn, first, last).rows


def rows(conn: psycopg.Connection[Any], query: str) -> list[tuple[Any, ...]]:
    return conn.execute(query).fetchall()


# --- summary tables --------------------------------------------------------


def test_logins_per_hour_count_each_kind_in_utc_hours(conn: psycopg.Connection[Any]) -> None:
    add(conn, T0 + timedelta(minutes=5))
    add(conn, T0 + timedelta(minutes=50), user="u2")
    add(conn, T0 + timedelta(minutes=55))  # u1 again: 3 logins, 2 users
    fail(conn, T0 + timedelta(minutes=10))
    add(conn, T0 + timedelta(minutes=11), "CLIENT_LOGIN", user="svc")
    add(conn, T0 + timedelta(minutes=12), "REFRESH_TOKEN")
    add(conn, T0 + timedelta(minutes=13), "LOGOUT")
    add(conn, T0 + timedelta(hours=1, minutes=1))  # next hour
    # Half-hour time zone: a 2-argument date_trunc would cut hours at :30 UTC.
    conn.execute("SET TIME ZONE 'Asia/Kolkata'")
    rebuild(conn)
    conn.execute("RESET TIME ZONE")
    got = rows(
        conn,
        """SELECT hour_start, logins, login_failures, client_logins, token_events, logouts,
                  users_logged_in, users_failed FROM summary_logins_hourly ORDER BY 1""",
    )
    assert got == [
        (T0, 3, 1, 1, 1, 1, 2, 1),
        (T0 + timedelta(hours=1), 1, 0, 0, 0, 0, 1, 0),
    ]


def test_hourly_totals_add_up_to_the_fact_table(conn: psycopg.Connection[Any]) -> None:
    for minute in range(0, 300, 7):
        add(conn, T0 + timedelta(minutes=minute), user=f"u{minute % 4}")
        if minute % 3 == 0:
            fail(conn, T0 + timedelta(minutes=minute, seconds=30))
    rebuild(conn)
    summed = rows(conn, "SELECT sum(logins), sum(login_failures) FROM summary_logins_hourly")
    facts = rows(
        conn,
        """SELECT count(*) FILTER (WHERE event_type = 'LOGIN'),
                  count(*) FILTER (WHERE event_type = 'LOGIN_ERROR') FROM fact_auth_events""",
    )
    assert summed == facts


def test_user_failure_rate_and_error_breakdown(conn: psycopg.Connection[Any]) -> None:
    add(conn, T0)
    for minute in (1, 2):
        fail(conn, T0 + timedelta(minutes=minute))
    add(conn, T0 + timedelta(minutes=3), "LOGIN_ERROR", error="user_disabled", ip="ip-b")
    # A name that doesn't exist: no user_id, grouped by the hash of the typed name.
    add(conn, T0, "LOGIN_ERROR", user=None, attempt_hash="h1", error="user_not_found")
    rebuild(conn)
    got = rows(
        conn,
        """SELECT user_key, logins, failures, failure_rate, invalid_credentials,
                  user_disabled, user_not_found, distinct_ips
             FROM summary_user_failures_daily ORDER BY 1""",
    )
    assert [(r[0], r[1], r[2], float(r[3]), *r[4:]) for r in got] == [
        ("u1", 1, 3, 0.75, 2, 1, 0, 2),
        ("unknown:h1", 0, 1, 1.0, 0, 0, 1, 1),
    ]


def test_admin_actions_per_actor_and_action(conn: psycopg.Connection[Any]) -> None:
    for target in ("t1", "t2", "t1"):
        add(conn, T0, "ADMIN_UPDATE_USER", user="staff1",
            details=f'{{"action": "disable_user", "target_user_id": "{target}"}}')  # fmt: skip
    add(conn, T0, "ADMIN_CREATE_USER", user="staff1", details='{"action": "create_user"}')
    rebuild(conn)
    got = rows(
        conn,
        """SELECT actor_user_id, action, actions, target_users
             FROM summary_admin_actions_daily ORDER BY action""",
    )
    assert got == [("staff1", "create_user", 1, 0), ("staff1", "disable_user", 3, 2)]


# --- suspicious activity ---------------------------------------------------


def suspicious(conn: psycopg.Connection[Any]) -> list[tuple[Any, ...]]:
    return rows(
        conn,
        """SELECT rule, subject, failures, peak, distinct_users, succeeded_after
             FROM suspicious_activity ORDER BY rule, subject""",
    )


def test_brute_force_needs_ten_failures_within_ten_minutes(conn: psycopg.Connection[Any]) -> None:
    for i in range(10):  # u1: 10 failures in 9 minutes → flagged
        fail(conn, T0 + timedelta(minutes=i), user="u1")
    for i in range(9):  # u2: 9 failures → one short
        fail(conn, T0 + timedelta(minutes=i), user="u2", ip="ip-b")
    for i in range(12):  # u3: 12 failures, but 4 minutes apart → at most 3 per window
        fail(conn, T0 + timedelta(minutes=4 * i), user="u3", ip="ip-c")
    rebuild(conn)
    assert suspicious(conn) == [("brute_force_user", "u1", 10, 10, 1, False)]


def test_brute_force_window_slides_across_clock_boundaries(
    conn: psycopg.Connection[Any],
) -> None:
    # 5 failures at 10:06-10:09:59 and 5 at 10:10-10:13: no fixed 10-minute
    # bucket (10:00-10:10, 10:10-10:20) holds 10, the sliding window does.
    for i in range(5):
        fail(conn, T0 + timedelta(minutes=6 + 0.8 * i))
        fail(conn, T0 + timedelta(minutes=10 + 0.8 * i))
    rebuild(conn)
    assert [r[:4] for r in suspicious(conn)] == [("brute_force_user", "u1", 10, 10)]


def test_brute_force_followed_by_a_successful_login_is_marked(
    conn: psycopg.Connection[Any],
) -> None:
    for i in range(10):
        fail(conn, T0 + timedelta(seconds=30 * i))
    add(conn, T0 + timedelta(minutes=7))  # the attacker got in
    rebuild(conn)
    assert suspicious(conn)[0][-1] is True


def test_password_spray_needs_five_accounts_from_one_ip_within_an_hour(
    conn: psycopg.Connection[Any],
) -> None:
    for i in range(5):  # ip-x: 5 accounts in 50 minutes → flagged
        fail(conn, T0 + timedelta(minutes=10 * i), user=f"v{i}", ip="ip-x")
    for i in range(4):  # ip-y: 4 accounts → one short
        fail(conn, T0 + timedelta(minutes=i), user=f"w{i}", ip="ip-y")
    for i in range(6):  # ip-z: 6 accounts over 2.5 hours → at most 3 per hour
        fail(conn, T0 + timedelta(minutes=30 * i), user=f"z{i}", ip="ip-z")
    rebuild(conn)
    assert suspicious(conn) == [("password_spray_ip", "ip-x", 5, 5, 5, False)]


def test_a_disabled_account_still_being_used_is_not_brute_force(
    conn: psycopg.Connection[Any],
) -> None:
    # Found on the live stack in M7: residents whose accounts an admin had
    # disabled kept logging in; every attempt failed with user_disabled (the
    # password doesn't matter), 10 within 10 minutes. Not password guessing.
    for i in range(15):
        add(conn, T0 + timedelta(seconds=30 * i), "LOGIN_ERROR", user="d1", error="user_disabled")
    for i in range(6):  # nor spraying, from one shared IP
        add(conn, T0 + timedelta(minutes=i), "LOGIN_ERROR", user=f"d{i + 2}", ip="ip-s",
            error="user_disabled")  # fmt: skip
    rebuild(conn)
    assert suspicious(conn) == []
    # It is still visible, per user, in the failure summary.
    got = rows(conn, "SELECT failures, user_disabled FROM summary_user_failures_daily "
                     "WHERE user_key = 'd1'")  # fmt: skip
    assert got == [(15, 15)]


def test_normal_failures_flag_nothing(conn: psycopg.Connection[Any]) -> None:
    # The simulator's worst normal case: give up after 3 wrong passwords.
    for user in range(20):
        for attempt in range(3):
            fail(conn, T0 + timedelta(minutes=user * 5, seconds=attempt * 20),
                 user=f"n{user}", ip=f"ip-{user}")  # fmt: skip
    rebuild(conn)
    assert suspicious(conn) == []


# --- rebuild semantics -----------------------------------------------------


def snapshot(conn: psycopg.Connection[Any]) -> list[list[tuple[Any, ...]]]:
    """Every summary row, without computed_at."""
    out = []
    for table in su.TABLES:
        cols = [
            r[0]
            for r in rows(
                conn,
                f"""SELECT column_name FROM information_schema.columns
                     WHERE table_name = '{table}' AND column_name <> 'computed_at'
                     ORDER BY ordinal_position""",
            )
        ]
        out.append(rows(conn, f"SELECT {', '.join(cols)} FROM {table} ORDER BY 1, 2, 3, 4"))
    return out


def test_rebuilding_twice_gives_the_same_rows(conn: psycopg.Connection[Any]) -> None:
    for i in range(12):
        fail(conn, T0 + timedelta(seconds=40 * i), user="u1", ip="ip-x")
        add(conn, T0 + timedelta(minutes=i), user=f"u{i}", ip="ip-x")
    first = rebuild(conn)
    before = snapshot(conn)
    assert rebuild(conn) == first
    assert snapshot(conn) == before


def test_only_the_lookback_days_are_rebuilt_and_late_events_are_picked_up(
    conn: psycopg.Connection[Any],
) -> None:
    old = T0 - timedelta(days=5)
    add(conn, old)
    add(conn, T0)
    rebuild(conn, old.date(), DAY)  # everything summarised once
    add(conn, old + timedelta(minutes=1))  # late events for both days
    add(conn, T0 + timedelta(minutes=1))
    first, last = su.lookback(DAY)
    assert (first, last) == (DAY - timedelta(days=2), DAY)
    rebuild(conn, first, last)
    got = rows(conn, "SELECT event_date, logins FROM summary_logins_hourly ORDER BY 1")
    # The old day keeps its old summary (outside the lookback); DAY includes the late event.
    assert got == [(old.date(), 1), (DAY, 2)]


def test_a_rebuild_that_fails_keeps_the_previous_summaries(
    conn: psycopg.Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    add(conn, T0)
    rebuild(conn)
    real = su.summary_sql

    def broken(table: str) -> str:
        return "SELECT 1/0" if table == "suspicious_activity" else real(table)

    monkeypatch.setattr(su, "summary_sql", broken)
    with pytest.raises(psycopg.errors.DivisionByZero):
        rebuild(conn)
    # The earlier tables were deleted and re-inserted in the same transaction,
    # which rolled back: the old rows are still there, and the lock is free.
    assert rows(conn, "SELECT logins FROM summary_logins_hourly") == [(1,)]
    held = rows(
        conn,
        f"""SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'
              AND objid = {su.SUMMARY_LOCK_ID} AND granted""",
    )
    assert held == [(0,)]


# --- the dashboard's read-only role -----------------------------------------


def test_dashboard_reader_can_read_summaries_but_not_raw_data_or_write(
    conn: psycopg.Connection[Any],
) -> None:
    add(conn, T0)
    rebuild(conn)
    with conn.transaction(force_rollback=True):
        conn.execute("SET LOCAL ROLE dashboard_reader")
        assert rows(conn, "SELECT count(*) FROM fact_auth_events") == [(1,)]
        assert rows(conn, "SELECT count(*) FROM summary_logins_hourly") == [(1,)]
        conn.execute("SELECT quarantine_id, rule_ids FROM quarantine_events")
    for forbidden in (
        "SELECT * FROM raw_events",  # raw IPs and typed usernames
        "SELECT event FROM quarantine_events",  # the same, as received
        "INSERT INTO summary_logins_hourly SELECT * FROM summary_logins_hourly",
        "DELETE FROM fact_auth_events",
        "CREATE TABLE x (a int)",
    ):
        with pytest.raises(psycopg.errors.InsufficientPrivilege):  # noqa: SIM117
            with conn.transaction(force_rollback=True):
                conn.execute("SET LOCAL ROLE dashboard_reader")
                conn.execute(forbidden)


def test_set_dashboard_password_quotes_safely(conn: psycopg.Connection[Any]) -> None:
    # A throwaway role: the real dashboard_reader is shared with the running stack.
    conn.execute("DROP ROLE IF EXISTS pipeline_test_role")
    conn.execute("CREATE ROLE pipeline_test_role LOGIN")
    try:
        set_dashboard_password(conn, "it's'; DROP ROLE pipeline; --", role="pipeline_test_role")
        stored = rows(
            conn, "SELECT rolpassword FROM pg_authid WHERE rolname = 'pipeline_test_role'"
        )
        assert stored[0][0].startswith("SCRAM-SHA-256$")  # hashed, never stored as given
        assert rows(conn, "SELECT count(*) FROM pg_roles WHERE rolname = 'pipeline'") == [(1,)]
        with pytest.raises(ValueError):
            set_dashboard_password(conn, "", role="pipeline_test_role")
    finally:
        conn.execute("DROP ROLE pipeline_test_role")
