"""Daily summaries and suspicious activity, rebuilt for a lookback of days (ADR 0027).

Plain English: the warden's report. Each hour the last 3 days of the report
are torn out and rewritten from the register. An entry the guard wrote late
(or a day reloaded by a backfill) therefore ends up in the right day's report,
and rewriting the same days twice gives the same report.

How: one transaction, in one snapshot (REPEATABLE READ). For every summary
table, `DELETE` the days, then `INSERT ... SELECT` them again from
fact_auth_events with the SQL in sql/summaries/<table>.sql. Readers (Grafana)
see either the old days or the new days, never a half-rebuilt mix.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from pipeline.db import SQL_DIR

log = logging.getLogger(__name__)

SUMMARY_SQL_DIR = SQL_DIR / "summaries"
# Order matters only for readability of logs; the tables are independent.
TABLES = (
    "summary_logins_hourly",
    "summary_user_failures_daily",
    "summary_admin_actions_daily",
    "suspicious_activity",
)
# Days rebuilt each run, counting back from the reference day (inclusive):
# today, yesterday and the day before. Events later than that are still
# loaded (by the daily reconciliation or a backfill) but only reach the
# summaries through a manual rebuild (RUNBOOK).
LOOKBACK_DAYS = 3
# One rebuild at a time. A session lock, taken BEFORE the transaction: under
# REPEATABLE READ a second rebuild that waited for the first inside its own
# transaction would still see the old snapshot and fail on the rows the
# first one replaced ("could not serialize access").
SUMMARY_LOCK_ID = 7_201_004

# Suspicious-activity thresholds (ADR 0027). Chosen against the simulator's
# normal traffic, where a person gives up after at most 3 wrong passwords.
BRUTE_FORCE_FAILURES = 10
BRUTE_FORCE_WINDOW = timedelta(minutes=10)
SPRAY_ACCOUNTS = 5
SPRAY_WINDOW = timedelta(hours=1)


@dataclass
class RebuildResult:
    first_day: date
    last_day: date
    rows: dict[str, int] = field(default_factory=dict)  # table -> rows written
    seconds: float = 0.0

    def summary(self) -> dict[str, Any]:
        return {
            "first_day": self.first_day.isoformat(),
            "last_day": self.last_day.isoformat(),
            "rows": self.rows,
            "seconds": round(self.seconds, 3),
        }


def lookback(day: date, days: int = LOOKBACK_DAYS) -> tuple[date, date]:
    """(first_day, last_day): `days` days ending with `day`, inclusive."""
    if days < 1:
        raise ValueError("lookback must be at least 1 day")
    return day - timedelta(days=days - 1), day


def summary_sql(table: str, directory: Path = SUMMARY_SQL_DIR) -> str:
    if table not in TABLES:
        raise ValueError(f"unknown summary table {table!r}")
    return (directory / f"{table}.sql").read_text()


def rebuild_summaries(
    conn: psycopg.Connection[Any], first_day: date, last_day: date
) -> RebuildResult:
    """Replace every summary table's rows for first_day..last_day (inclusive)."""
    if last_day < first_day:
        raise ValueError(f"last_day {last_day} is before first_day {first_day}")
    params = {
        "first_day": first_day,
        "last_day": last_day,
        "bf_failures": BRUTE_FORCE_FAILURES,
        "bf_window": BRUTE_FORCE_WINDOW,
        "spray_accounts": SPRAY_ACCOUNTS,
        "spray_window": SPRAY_WINDOW,
    }
    result = RebuildResult(first_day, last_day)
    started = time.monotonic()
    conn.execute("SELECT pg_advisory_lock(%s)", (SUMMARY_LOCK_ID,))
    try:
        with conn.transaction():
            # Every query below sees the same snapshot of fact_auth_events, so
            # the four tables agree with each other even while loads commit.
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            for table in TABLES:
                conn.execute(
                    sql.SQL(
                        "DELETE FROM {} WHERE event_date BETWEEN %(first_day)s AND %(last_day)s"
                    ).format(sql.Identifier(table)),
                    params,
                )
                cur = conn.execute(summary_sql(table), params)
                result.rows[table] = cur.rowcount
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SUMMARY_LOCK_ID,))
    result.seconds = time.monotonic() - started
    log.info("summaries rebuilt for %s..%s: %s", first_day, last_day, result.rows)
    return result
