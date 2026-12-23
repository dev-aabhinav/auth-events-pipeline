"""Time every Grafana panel query, as the dashboard's read-only role.

    PYTHONPATH=. .venv/bin/python -m bench.m8.dashboard_queries [--repeat 20] [--days 3]

Grafana's macros are replaced as Grafana does, for the last `--days` days.
Each query runs `--repeat` times inside a rolled-back transaction under
`SET LOCAL ROLE dashboard_reader`; server time is measured client-side around
execute + fetch (the same connection, so no reconnect cost). For queries on
fact_auth_events, EXPLAIN shows how many daily partitions the plan reads,
against how many exist: partition pruning at work.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import timedelta

from bench.m8.common import ROOT, machine, percentile, settings, utc_now
from pipeline.db import connect

DASHBOARD = ROOT / "deploy/grafana/dashboards/auth-events.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", type=int, default=20)
    parser.add_argument("--days", type=int, default=3)
    args = parser.parse_args(argv)
    now = utc_now()
    start, end = now - timedelta(days=args.days), now
    between = f"BETWEEN '{start.isoformat()}' AND '{end.isoformat()}'"

    def expand(query: str) -> str:
        query = re.sub(r"\$__timeFilter\((\w+)\)", rf"\1 {between}", query)
        query = query.replace("$__timeFrom()", f"'{start.isoformat()}'")
        return query.replace("$__timeTo()", f"'{end.isoformat()}'")

    panels = json.loads(DASHBOARD.read_text())["panels"]
    print(f"# dashboard queries at {now.isoformat(timespec='seconds')}, range {args.days} days, "
          f"{args.repeat} runs each, as dashboard_reader; {machine()}")  # fmt: skip
    print("panel\trows\tp50_ms\tp95_ms\tmax_ms\tpartitions_read")
    with connect(settings()) as conn:
        total = conn.execute(
            """SELECT count(*) FROM pg_inherits
                WHERE inhparent = 'fact_auth_events'::regclass"""
        ).fetchone()
        n_partitions = total[0] if total else 0
        for panel in panels:
            for target in panel.get("targets", []):
                query = expand(target["rawSql"])
                times, rows = [], 0
                with conn.transaction(force_rollback=True):
                    conn.execute("SET LOCAL ROLE dashboard_reader")
                    for _ in range(args.repeat):
                        began = time.perf_counter()
                        rows = len(conn.execute(query).fetchall())
                        times.append((time.perf_counter() - began) * 1000)
                    read = "-"
                    if "fact_auth_events" in query:
                        plan = conn.execute("EXPLAIN (FORMAT JSON) " + query).fetchone()
                        names = set(re.findall(r'"Relation Name": "(fact_auth_events_[^"]+)"',
                                               json.dumps(plan)))  # fmt: skip
                        read = f"{len(names)} of {n_partitions}"
                print(f"{panel['title']}\t{rows}\t{percentile(times, 50):.2f}\t"
                      f"{percentile(times, 95):.2f}\t{max(times):.2f}\t{read}")  # fmt: skip
    return 0


if __name__ == "__main__":
    sys.exit(main())
