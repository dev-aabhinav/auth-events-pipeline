"""Pipeline command line:  python -m pipeline <command>

    migrate                          apply pending SQL migrations to the warehouse
                                     (and set the dashboard role's password if
                                     DASHBOARD_DB_PASSWORD is set)
    extract [--start T --end T]      extract one interval and land raw pages
            [--run-id ID] [--backfill]
    transform --run-id ID [--sample N]
                                     transform and validate what a run landed;
                                     store its quarantine; print counts (and N
                                     sample clean rows)
    load --run-id ID                 transform a run's raw pages and load them
                                     into fact_auth_events, moving the
                                     watermark in the same transaction
    run [--start T --end T]          the whole pipeline for one interval:
        [--run-id ID] [--backfill]   extract, transform, load; recorded in
                                     pipeline_runs
    summaries [--day D] [--days N]   rebuild the summary tables and
                                     suspicious_activity for N days (default 3)
                                     ending with D (default today, UTC)
    bigquery-sync                    copy changed days to BigQuery (needs
        [--start-date D --end-date D]  BIGQUERY_PROJECT and a key file); with
                                     dates, re-copy exactly those days
    bigquery-check --start-date D --end-date D
                                     rows per day, PostgreSQL vs BigQuery

Without --start/--end, extract and run cover the last full 15-minute interval
(e.g. at 10:52 it covers [10:30, 10:45)), like the Airflow schedule will.
Times are ISO 8601 and must include a time zone, e.g. 2026-12-20T10:30:00Z.
Dates are YYYY-MM-DD (UTC days); both ends are included.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta

from pipeline.config import load_settings
from pipeline.db import connect, migrate, set_dashboard_password
from pipeline.keycloak_client import client_from_settings
from pipeline.run_extract import run_extract
from pipeline.run_pipeline import run_load, run_pipeline
from pipeline.run_transform import run_transform, user_lookup
from pipeline.window import last_full_interval


def _utc(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError(f"time zone required: {text}")
    return value.astimezone(UTC)


def _days(start: date | None, end: date | None) -> list[date] | None:
    """All days start..end inclusive; None when no range was given."""
    if start is None and end is None:
        return None
    if start is None or end is None:
        raise SystemExit("give both --start-date and --end-date")
    if end < start:
        raise SystemExit("--end-date is before --start-date")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pipeline", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("migrate", help="apply pending SQL migrations")
    ex = sub.add_parser("extract", help="extract one interval and land raw pages")
    ex.add_argument("--start", type=_utc)
    ex.add_argument("--end", type=_utc)
    ex.add_argument("--run-id")
    ex.add_argument("--backfill", action="store_true", help="ignore the watermark")
    tr = sub.add_parser("transform", help="transform and validate a run's raw pages")
    tr.add_argument("--run-id", required=True)
    tr.add_argument("--sample", type=int, default=0, help="print N clean rows")
    lo = sub.add_parser("load", help="transform and load a run's raw pages")
    lo.add_argument("--run-id", required=True)
    rn = sub.add_parser("run", help="extract, transform and load one interval")
    rn.add_argument("--start", type=_utc)
    rn.add_argument("--end", type=_utc)
    rn.add_argument("--run-id")
    rn.add_argument("--backfill", action="store_true", help="ignore the watermark")
    su = sub.add_parser("summaries", help="rebuild summaries for a range of days")
    su.add_argument("--day", type=date.fromisoformat, help="last day (default: today, UTC)")
    su.add_argument("--days", type=int, default=3, help="number of days (default 3)")
    bs = sub.add_parser("bigquery-sync", help="copy changed days to BigQuery")
    bs.add_argument("--start-date", type=date.fromisoformat)
    bs.add_argument("--end-date", type=date.fromisoformat)
    bc = sub.add_parser("bigquery-check", help="compare rows per day with BigQuery")
    bc.add_argument("--start-date", type=date.fromisoformat, required=True)
    bc.add_argument("--end-date", type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)

    settings = load_settings()
    if args.command.startswith("bigquery") and not settings.bigquery_enabled:
        raise SystemExit("BigQuery is not configured: set BIGQUERY_PROJECT and "
                         "GOOGLE_APPLICATION_CREDENTIALS (docs/RUNBOOK.md)")  # fmt: skip
    with connect(settings) as conn:
        if args.command == "bigquery-sync":
            from pipeline import bigquery_sync as bq  # imported only when used

            synced = bq.sync_bigquery(
                settings,
                conn,
                bq.client_from_settings(settings),
                today=datetime.now(UTC).date(),
                days=_days(args.start_date, args.end_date),
            )
            print(json.dumps(synced.summary()))
            return 0
        if args.command == "bigquery-check":
            from pipeline import bigquery_sync as bq

            days = _days(args.start_date, args.end_date) or []
            counts = bq.compare_daily_counts(
                settings, conn, bq.client_from_settings(settings), days[0], days[-1]
            )
            for day_counts in counts:
                print(json.dumps(day_counts))
            return 0 if all(c["match"] for c in counts) else 1
        if args.command == "migrate":
            applied = migrate(conn)
            if settings.dashboard_db_password:
                set_dashboard_password(conn, settings.dashboard_db_password)
            password_set = bool(settings.dashboard_db_password)
            print(json.dumps({"applied": applied, "dashboard_password_set": password_set}))
            return 0
        if args.command == "summaries":
            from pipeline.summaries import lookback, rebuild_summaries

            first, last = lookback(args.day or datetime.now(UTC).date(), args.days)
            print(json.dumps(rebuild_summaries(conn, first, last).summary()))
            return 0
        if args.command == "transform":
            users = user_lookup(client_from_settings(settings).list_users())
            result = run_transform(settings, conn, args.run_id, users)
            for t in result.streams:
                print(json.dumps({"run_id": args.run_id, **asdict(t)}))
            sample = result.rows.head(args.sample).astype(object)
            for row in sample.where(sample.notna(), None).to_dict("records"):
                print(json.dumps({"sample_row": row}, default=str))
            return 0
        if args.command == "load":
            users = user_lookup(client_from_settings(settings).list_users())
            loaded = run_load(settings, conn, args.run_id, users)
            print(json.dumps({"run_id": args.run_id, "counts": asdict(loaded.counts),
                              "quarantined": loaded.quarantined,
                              "watermarks": loaded.watermarks}))  # fmt: skip
            return 0
        now = datetime.now(UTC)
        start, end = last_full_interval(now)
        start, end = args.start or start, args.end or end
        run_id = args.run_id or f"manual__{now.strftime('%Y%m%dT%H%M%SZ')}"
        if args.command == "run":
            outcome = run_pipeline(
                settings,
                conn,
                client_from_settings(settings),
                run_id,
                start,
                end,
                backfill=args.backfill,
            )
            print(json.dumps({"run_id": run_id, "attempt": outcome.attempt,
                              **outcome.metrics()}))  # fmt: skip
            return 0
        results = run_extract(
            settings,
            conn,
            client_from_settings(settings),
            run_id,
            start,
            end,
            backfill=args.backfill,
        )
        for r in results:
            print(json.dumps({"run_id": run_id, **asdict(r)}, default=str))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
