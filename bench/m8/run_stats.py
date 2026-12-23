"""Statistics over the pipeline's own run records (pipeline_runs) for a time range.

    PYTHONPATH=. .venv/bin/python -m bench.m8.run_stats --from ISO --to ISO \
        [--session-log TSV] [--db warehouse]

Takes the scheduled runs (`scheduled__*`) whose interval ends in (from, to].
Each run gets a class from the session log (never from its own counts):
- "spike": its interval holds most of a spike scenario (the peak run);
- "after_spike": only its overlap window (the 10 minutes it re-reads before
  its interval) reaches into a spike, so it re-reads the spike's events;
- "normal": neither. Prints every run, then per class: rows per run
(typical = p50, peak = max) and seconds per run and per step (p50 / p95 /
max, nearest-rank). Also:
- load latency: for rows first inserted by these runs, loaded_at - event_time;
- quarantine share: distinct quarantined events / distinct events seen, by rule.
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from bench.m8.common import machine, percentile, settings, utc_now
from pipeline.db import connect

STEPS = ("extract", "user_lookup", "transform", "load")


def spike_windows(log: Path | None) -> list[tuple[datetime, datetime]]:
    if log is None:
        return []
    with log.open() as f:
        rows = [r for r in csv.DictReader(f, delimiter="\t") if r.get("mode") == "spike"]
    return [(datetime.fromisoformat(r["started_utc"]), datetime.fromisoformat(r["finished_utc"]))
            for r in rows]  # fmt: skip


def classify(
    start: datetime, end: datetime, spikes: list[tuple[datetime, datetime]], overlap: timedelta
) -> str:
    def shared(a: datetime, b: datetime, s: datetime, e: datetime) -> float:
        return max(0.0, (min(b, e) - max(a, s)).total_seconds())

    if any(shared(start, end, s, e) > (e - s).total_seconds() / 2 for s, e in spikes):
        return "spike"
    if any(shared(start - overlap, end, s, e) > 0 for s, e in spikes):
        return "after_spike"
    return "normal"


def stats_line(name: str, values: list[float], digits: int = 0) -> str:
    if not values:
        return f"{name}: no values"
    fmt = f"{{:.{digits}f}}"
    return (
        f"{name}: p50 {fmt.format(percentile(values, 50))}"
        f" | p95 {fmt.format(percentile(values, 95))}"
        f" | max {fmt.format(max(values))} | n {len(values)}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=datetime.fromisoformat, required=True)
    parser.add_argument("--to", dest="end", type=datetime.fromisoformat, required=True)
    parser.add_argument("--session-log", type=Path)
    parser.add_argument("--db", default="warehouse")
    args = parser.parse_args(argv)
    spikes = spike_windows(args.session_log)
    overlap = timedelta(minutes=settings(args.db).extract_overlap_minutes)

    with connect(settings(args.db)) as conn:
        # Rows come back as tuple[object, ...]; Any lets the arithmetic below type-check.
        runs: list[tuple[Any, ...]] = conn.execute(
            """SELECT run_id, status, attempt, interval_start, interval_end,
                      extract(epoch FROM finished_at - started_at)::float,
                      events_extracted, rows_inserted, rows_updated, rows_unchanged,
                      rows_quarantined, step_seconds
                 FROM pipeline_runs
                WHERE run_id LIKE 'scheduled\\_\\_%%'
                  AND interval_end > %s AND interval_end <= %s
                ORDER BY interval_end""",
            (args.start, args.end),
        ).fetchall()
        run_ids = [r[0] for r in runs]
        lag_rows: list[tuple[Any, ...]] = conn.execute(
            """SELECT extract(epoch FROM loaded_at - event_time)
                     FROM fact_auth_events
                    WHERE run_id = ANY(%s) AND loaded_at = updated_at
                      AND event_time > %s AND event_time <= %s""",
            (run_ids, args.start, args.end),
        ).fetchall()
        lags = [float(lag) for (lag,) in lag_rows]
        seen: tuple[Any, ...] | None = conn.execute(
            """SELECT count(*) FROM (
                   SELECT event_key FROM fact_auth_events
                    WHERE event_time > %(a)s AND event_time <= %(b)s
                   UNION
                   SELECT event_key FROM quarantine_events
                    WHERE event_time > %(a)s AND event_time <= %(b)s
               ) s""",
            {"a": args.start, "b": args.end},
        ).fetchone()
        by_rule: list[tuple[Any, ...]] = conn.execute(
            """SELECT rule, count(DISTINCT event_key)
                 FROM quarantine_events, unnest(rule_ids) AS rule
                WHERE event_time > %s AND event_time <= %s
                GROUP BY rule ORDER BY 2 DESC, 1""",
            (args.start, args.end),
        ).fetchall()
        held: tuple[Any, ...] | None = conn.execute(
            """SELECT count(DISTINCT event_key) FROM quarantine_events
                WHERE event_time > %s AND event_time <= %s""",
            (args.start, args.end),
        ).fetchone()

    print(
        f"# scheduled runs with interval end in ({args.start.isoformat()}, {args.end.isoformat()}]"
    )
    print(f"# at {utc_now().isoformat(timespec='seconds')}; {machine()}")
    print("run_id\tclass\tstatus\tattempt\textracted\tinserted\tupdated\tunchanged\t"
          "quarantined\twall_s\t" + "\t".join(f"{s}_s" for s in STEPS))  # fmt: skip
    classes: dict[str, list[tuple[Any, ...]]] = {"normal": [], "spike": [], "after_spike": []}
    for r in runs:
        _, status, attempt, i_start, i_end, wall, ext, ins, upd, unch, quar, steps = r
        cls = classify(i_start, i_end, spikes, overlap)
        classes[cls].append(r)
        step_text = "\t".join(f"{(steps or {}).get(s, 0):.3f}" for s in STEPS)
        print(f"{r[0]}\t{cls}\t{status}\t{attempt}\t{ext}\t{ins}\t{upd}\t{unch}\t{quar}\t"
              f"{wall:.3f}\t{step_text}")  # fmt: skip

    for cls, rows in [("all", runs), *classes.items()]:
        ok = [r for r in rows if r[1] == "success"]
        print(f"\n## {cls}: {len(rows)} runs, {len(ok)} succeeded, "
              f"{sum(r[2] > 1 for r in rows)} needed a retry")  # fmt: skip
        if not ok:
            continue
        print(stats_line("events extracted per run", [r[6] for r in ok]))
        print(stats_line("rows inserted per run", [r[7] for r in ok]))
        print(stats_line("rows unchanged per run (overlap re-reads)", [r[9] for r in ok]))
        print(stats_line("seconds per run (wall)", [r[5] for r in ok], 3))
        for step in STEPS:
            print(stats_line(f"seconds in {step}", [(r[11] or {}).get(step, 0.0) for r in ok], 3))

    print()
    print(stats_line("load latency, minutes (loaded_at - event_time)", [x / 60 for x in lags], 1))
    total_seen = seen[0] if seen else 0
    total_held = held[0] if held else 0
    share = 100 * total_held / total_seen if total_seen else 0.0
    print(f"quarantine share: {total_held} of {total_seen} distinct events ({share:.3f}%)")
    for rule, n in by_rule:
        print(f"  {rule}: {n}")
    counts = Counter(r[1] for r in runs)
    print(f"run status: {dict(counts)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
