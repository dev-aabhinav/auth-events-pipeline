"""Daily housekeeping: health checks, reconciliation of yesterday, retention.

Run by the `auth_events_maintenance` DAG once a day.

Plain English (hostel register):
- health check: the warden checks that the bookmark is recent (the clerk has
  not stopped copying) and that nothing was filed in the "no date" folder;
- reconciliation: once a day, the clerk re-copies the whole of yesterday's
  logbook; copying twice never makes two entries, so this only adds lines
  that arrived too late for the 15-minute rounds;
- retention: raw photocopies and the "check later" tray are shredded after
  30 days (privacy, ADR 0020); the neat register is kept.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import psycopg

from pipeline.partitions import PARENT
from pipeline.state import get_watermark
from pipeline.streams import STREAMS

# ADR 0020: raw payloads (with real IPs and usernames) and quarantined events
# are kept for 30 days, long enough to replay or debug a month of runs.
RAW_RETENTION_DAYS = 30
QUARANTINE_RETENTION_DAYS = 30
# The incremental DAG runs every 15 minutes, and a run moves the watermark to
# the end of its interval, which is up to 15 minutes behind "now" plus the
# run's own delay. More than an hour behind means about four runs in a row did
# not load: the DAG is paused, failing, or the scheduler is down.
MAX_WATERMARK_LAG = timedelta(hours=1)


class HealthCheckError(RuntimeError):
    """One or more health checks failed; the message lists every problem."""


@dataclass(frozen=True)
class RetentionResult:
    raw_events_deleted: int
    quarantine_events_deleted: int


def previous_day(logical_date: datetime) -> tuple[date, datetime, datetime]:
    """The UTC calendar day before `logical_date`, and its `[00:00, next 00:00)` interval."""
    # .date() and datetime.combine return standard types even when Airflow
    # passes a pendulum DateTime (see orchestration.plain_utc).
    day = logical_date.astimezone(UTC).date() - timedelta(days=1)
    start = datetime.combine(day, time(0), UTC)
    return day, start, start + timedelta(days=1)


def reconcile_run_id(day: date) -> str:
    """One stable run id per reconciled day, so re-running the task replaces its raw pages."""
    return f"reconcile__{day.isoformat()}"


def health_problems(
    conn: psycopg.Connection[Any], now: datetime, max_lag: timedelta = MAX_WATERMARK_LAG
) -> list[str]:
    """Every failed check, as one readable sentence each. Empty list = healthy."""
    problems: list[str] = []
    for stream in STREAMS:
        watermark = get_watermark(conn, stream)
        if watermark is None:
            problems.append(f"{stream} stream: no watermark yet (no run has loaded)")
        elif now - watermark > max_lag:
            lag_minutes = int((now - watermark).total_seconds() // 60)
            problems.append(
                f"{stream} stream: watermark {watermark.isoformat()} is {lag_minutes} min "
                f"behind (limit {int(max_lag.total_seconds() // 60)} min)"
            )
    # The load creates each day's partition before inserting, so rows in the
    # default partition mean a bug (or a manual insert) and would also block
    # creating that day's partition later.
    row = conn.execute(f"SELECT count(*) FROM {PARENT}_default").fetchone()
    in_default = 0 if row is None else int(row[0])
    if in_default:
        problems.append(f"{in_default} rows in {PARENT}_default (expected 0)")
    return problems


def check_health(
    conn: psycopg.Connection[Any], now: datetime, max_lag: timedelta = MAX_WATERMARK_LAG
) -> None:
    """Raise HealthCheckError listing every problem (Airflow then alerts)."""
    problems = health_problems(conn, now, max_lag)
    if problems:
        raise HealthCheckError("; ".join(problems))


def apply_retention(
    conn: psycopg.Connection[Any],
    now: datetime,
    raw_days: int = RAW_RETENTION_DAYS,
    quarantine_days: int = QUARANTINE_RETENTION_DAYS,
) -> RetentionResult:
    """Delete raw pages and quarantined events older than the retention period.

    Both deletes are in one transaction: a crash leaves either both done or
    neither (re-running the next day finishes the job either way). Both use
    indexed timestamp columns (raw_events.fetched_at, quarantined_at).
    Rows in fact_auth_events are not touched: they hold only hashed IPs.
    """
    with conn.transaction():
        raw = conn.execute(
            "DELETE FROM raw_events WHERE fetched_at < %s",
            (now - timedelta(days=raw_days),),
        ).rowcount
        quarantined = conn.execute(
            "DELETE FROM quarantine_events WHERE quarantined_at < %s",
            (now - timedelta(days=quarantine_days),),
        ).rowcount
    return RetentionResult(raw_events_deleted=raw, quarantine_events_deleted=quarantined)
