"""Backfill and crash measurements on real (synthetic) Keycloak data, in scratch databases.

    PYTHONPATH=. .venv/bin/python -m bench.m8.backfill --start ISO --end ISO
        [--crash-start ISO --crash-end ISO]

Never touches the live `warehouse` database. Two scratch databases on the same
server are dropped and re-created:

warehouse_bench (backfill):
  1. backfill [start, end) one UTC day per run (`run_pipeline(..., backfill=True)`),
     timed per day;
  2. reconcile against Keycloak (bench/m8/reconcile.py);
  3. the same backfill again: every row must come back unchanged, none inserted.

warehouse_crash (crash between load and watermark, and at every other checkpoint):
  1. extract once, up to crash-end, in incremental mode (a watermark to protect;
     with none stored yet, the window starts at the initial lookback);
  2. for each checkpoint, a child process starts the load and dies there with
     os._exit(9) (tests/integration/crash_child.py); after each: fact rows,
     watermark and staging must be exactly as before (nothing kept);
  3. the load again, normally: reconcile the window, then load once more
     (all unchanged).
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta
from typing import Any

import psycopg

from bench.m8 import reconcile
from bench.m8.common import ROOT, dotenv, machine, settings, utc_now
from pipeline.config import Settings
from pipeline.db import connect, migrate
from pipeline.keycloak_client import client_from_settings
from pipeline.run_extract import run_extract
from pipeline.run_pipeline import run_load, run_pipeline
from pipeline.run_transform import user_lookup

CHECKPOINTS = ("partitions_created", "staged", "upserted", "watermark_moved")


def fresh_database(name: str) -> Settings:
    admin = settings("warehouse").warehouse_connect_kwargs()
    with psycopg.connect(**admin, autocommit=True) as conn:  # type: ignore[arg-type]
        conn.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {name}")
    target = settings(name)
    with connect(target) as conn:
        migrate(conn)
    return target


def days(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    out = []
    day = start
    while day < end:
        nxt = min(day.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1), end)
        out.append((day, nxt))
        day = nxt
    return out


def backfill_pass(target: Settings, start: datetime, end: datetime, tag: str) -> dict[str, float]:
    api = client_from_settings(target)
    totals = {"seconds": 0.0, "extracted": 0, "inserted": 0, "unchanged": 0, "quarantined": 0}
    print("run_id\tseconds\textracted\tinserted\tupdated\tunchanged\tquarantined\tsteps")
    with connect(target) as conn:
        for a, b in days(start, end):
            run_id = f"m8-{tag}-{a:%Y%m%d}"
            began = time.monotonic()
            result = run_pipeline(target, conn, api, run_id, a, b, backfill=True)
            seconds = time.monotonic() - began
            m: dict[str, Any] = result.metrics()
            print(f"{run_id}\t{seconds:.3f}\t{m['events_extracted']}\t{m['rows_inserted']}\t"
                  f"{m['rows_updated']}\t{m['rows_unchanged']}\t{m['rows_quarantined']}\t"
                  f"{m['step_seconds']}")  # fmt: skip
            totals["seconds"] += seconds
            totals["extracted"] += m["events_extracted"]
            totals["inserted"] += m["rows_inserted"]
            totals["unchanged"] += m["rows_unchanged"]
            totals["quarantined"] += m["rows_quarantined"]
    rate = totals["extracted"] / totals["seconds"] if totals["seconds"] else 0.0
    print(f"TOTAL {tag}: {totals['extracted']} events in {totals['seconds']:.2f} s "
          f"({rate:.0f} events/s); inserted {totals['inserted']}, "
          f"unchanged {totals['unchanged']}, quarantined {totals['quarantined']}")  # fmt: skip
    return totals


def state(conn: psycopg.Connection[Any]) -> tuple[Any, ...]:
    row = conn.execute(
        """SELECT (SELECT count(*) FROM fact_auth_events),
                  (SELECT count(DISTINCT event_key) FROM fact_auth_events),
                  (SELECT coalesce(json_object_agg(stream, watermark ORDER BY stream)::text, '{}')
                     FROM pipeline_state),
                  (SELECT count(*) FROM pg_class WHERE relname = 'stage_fact_auth_events')"""
    ).fetchone()
    assert row is not None
    return tuple(row)


def crash_test(start: datetime, end: datetime) -> bool:
    target = fresh_database("warehouse_crash")
    api = client_from_settings(target)
    run_id = "m8-crash"
    with connect(target) as conn:
        extracted = run_extract(target, conn, api, run_id, start, end)
        # Incremental mode with no watermark yet: the window starts at the
        # initial lookback, not at `start`; reconcile what was really read.
        window_start = min(s.window.start for s in extracted)
        print(f"extracted {sum(s.events for s in extracted)} events, window "
              f"{window_start.isoformat()} .. {end.isoformat()}")  # fmt: skip
        before = state(conn)
    print(f"before: fact rows, distinct keys, watermarks, staging tables = {before}")
    env = {**os.environ, **dotenv(), "WAREHOUSE_HOST": "localhost", "WAREHOUSE_PORT": "5433",
           "KEYCLOAK_URL": "http://localhost:8080", "PYTHONPATH": str(ROOT)}  # fmt: skip
    ok = True
    for checkpoint in CHECKPOINTS:
        child = subprocess.run(
            [sys.executable, "-m", "tests.integration.crash_child", "warehouse_crash", run_id,
             checkpoint],
            env=env, cwd=ROOT, check=False,
        )  # fmt: skip
        with connect(target) as conn:
            after = state(conn)
        kept_nothing = after == before
        ok = ok and child.returncode == 9 and kept_nothing
        print(f"killed at {checkpoint}: exit {child.returncode}; after = {after}; "
              f"{'nothing kept' if kept_nothing else 'CHANGED'}")  # fmt: skip
    with connect(target) as conn:
        users = user_lookup(api.list_users())
        first = run_load(target, conn, run_id, users)
        again = run_load(target, conn, run_id, users)
        final = state(conn)
    print(f"load after the crashes: {first.counts}")
    print(f"load once more: {again.counts}")
    print(f"final: fact rows, distinct keys, watermarks, staging tables = {final}")
    ok = ok and final[0] == final[1] and again.counts.inserted == 0
    code = reconcile.main(["--db", "warehouse_crash", "--since", window_start.isoformat(),
                           "--until", end.isoformat()])  # fmt: skip
    return ok and code == 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=datetime.fromisoformat, required=True)
    parser.add_argument("--end", type=datetime.fromisoformat, required=True)
    parser.add_argument("--crash-start", type=datetime.fromisoformat)
    parser.add_argument("--crash-end", type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    print(f"# M8 backfill bench at {utc_now().isoformat(timespec='seconds')}; {machine()}")

    print("\n## 1. backfill into an empty database, one run per UTC day")
    target = fresh_database("warehouse_bench")
    first = backfill_pass(target, args.start, args.end, "backfill")
    print("\n## 2. reconcile against Keycloak")
    code = reconcile.main(["--db", "warehouse_bench", "--since", args.start.isoformat(),
                           "--until", args.end.isoformat()])  # fmt: skip
    print("\n## 3. the same backfill again")
    second = backfill_pass(target, args.start, args.end, "again")
    with connect(target) as conn:
        rows, keys, *_ = state(conn)
    print(f"fact rows {rows}, distinct keys {keys}, duplicates {rows - keys}")
    ok = code == 0 and second["inserted"] == 0 and rows == keys
    ok = ok and second["unchanged"] == first["inserted"]

    if args.crash_start and args.crash_end:
        print("\n## 4. crash at every load checkpoint, then load")
        ok = crash_test(args.crash_start, args.crash_end) and ok
    print("\nRESULT:", "OK" if ok else "UNEXPECTED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
