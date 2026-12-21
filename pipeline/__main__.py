"""Pipeline command line:  python -m pipeline <command>

    migrate                          apply pending SQL migrations to the warehouse
    extract [--start T --end T]      extract one interval and land raw pages
            [--run-id ID] [--backfill]
    transform --run-id ID [--sample N]
                                     transform and validate what a run landed;
                                     store its quarantine; print counts (and N
                                     sample clean rows)

Without --start/--end, extract covers the last full 15-minute interval
(e.g. at 10:52 it covers [10:30, 10:45)), like the Airflow schedule will.
Times are ISO 8601 and must include a time zone, e.g. 2026-12-20T10:30:00Z.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, datetime, timedelta

from pipeline.config import Settings, load_settings
from pipeline.db import connect, migrate
from pipeline.keycloak_client import KeycloakClient
from pipeline.run_extract import run_extract
from pipeline.run_transform import run_transform, user_lookup

INTERVAL = timedelta(minutes=15)


def last_full_interval(now: datetime) -> tuple[datetime, datetime]:
    """The most recent complete 15-minute interval before `now` (UTC)."""
    floored = now.replace(minute=now.minute - now.minute % 15, second=0, microsecond=0)
    return floored - INTERVAL, floored


def _utc(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError(f"time zone required: {text}")
    return value.astimezone(UTC)


def _client(settings: Settings) -> KeycloakClient:
    return KeycloakClient(
        settings.keycloak_url,
        settings.keycloak_realm,
        settings.pipeline_client_id,
        settings.pipeline_client_secret,
        timeout_s=settings.http_timeout_seconds,
        max_attempts=settings.http_max_attempts,
    )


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
    args = parser.parse_args(argv)

    settings = load_settings()
    with connect(settings) as conn:
        if args.command == "migrate":
            print(json.dumps({"applied": migrate(conn)}))
            return 0
        if args.command == "transform":
            users = user_lookup(_client(settings).list_users())
            result = run_transform(settings, conn, args.run_id, users)
            for t in result.streams:
                print(json.dumps({"run_id": args.run_id, **asdict(t)}))
            sample = result.rows.head(args.sample).astype(object)
            for row in sample.where(sample.notna(), None).to_dict("records"):
                print(json.dumps({"sample_row": row}, default=str))
            return 0
        now = datetime.now(UTC)
        start, end = last_full_interval(now)
        start, end = args.start or start, args.end or end
        run_id = args.run_id or f"manual__{now.strftime('%Y%m%dT%H%M%SZ')}"
        results = run_extract(
            settings, conn, _client(settings), run_id, start, end, backfill=args.backfill
        )
        for r in results:
            print(json.dumps({"run_id": run_id, **asdict(r)}, default=str))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
