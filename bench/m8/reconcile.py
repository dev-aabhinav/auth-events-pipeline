"""Compare a warehouse database with Keycloak, event by event (the ground truth).

    PYTHONPATH=. .venv/bin/python -m bench.m8.reconcile [--db warehouse] [--since ISO] [--until ISO]

For every stream and UTC day, every Keycloak event in [since, until) must be in
fact_auth_events or in quarantine_events, and in the fact table exactly once.
- `--until` defaults to the database's lowest watermark (what should already
  be loaded);
- `--since` defaults to the beginning (everything Keycloak still holds).
Prints one line per stream and day and exits 1 on any duplicate, missing or
extra event. Keys are compared as sets: `user:<id>` / `admin:<id>`.
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from datetime import UTC, datetime
from typing import Any

from bench.m8.common import REALM, epoch_ms, keycloak_sql, machine, settings, utc_now
from pipeline.db import connect

# Keycloak stores epoch milliseconds; the day is the UTC day, as in event_date.
KEYCLOAK_EVENTS = """
SELECT 'user:' || e.id,
       to_char(to_timestamp(e.event_time / 1000.0) AT TIME ZONE 'UTC', 'YYYY-MM-DD')
  FROM event_entity e JOIN realm r ON r.id = e.realm_id
 WHERE r.name = '{realm}' AND e.event_time >= {since} AND e.event_time < {until}
UNION ALL
SELECT 'admin:' || a.id,
       to_char(to_timestamp(a.admin_event_time / 1000.0) AT TIME ZONE 'UTC', 'YYYY-MM-DD')
  FROM admin_event_entity a JOIN realm r ON r.id = a.realm_id
 WHERE r.name = '{realm}' AND a.admin_event_time >= {since} AND a.admin_event_time < {until}
"""
COLUMNS = ("keycloak", "loaded", "quarantined", "duplicates", "missing", "extra")
BEGINNING = datetime(1970, 1, 1, tzinfo=UTC)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="warehouse")
    parser.add_argument("--since", type=datetime.fromisoformat, default=BEGINNING)
    parser.add_argument("--until", type=datetime.fromisoformat, help="default: lowest watermark")
    args = parser.parse_args(argv)
    since: datetime = args.since

    with connect(settings(args.db)) as conn:
        until = args.until
        if until is None:
            row = conn.execute("SELECT min(watermark) FROM pipeline_state").fetchone()
            until = row[0] if row else None
        if until is None:
            sys.exit("no watermark: pass --until")
        fact: list[tuple[Any, ...]] = conn.execute(
            """SELECT event_key, to_char(event_date, 'YYYY-MM-DD') FROM fact_auth_events
                WHERE event_time >= %s AND event_time < %s""",
            (since, until),
        ).fetchall()
        quarantined = {
            key
            for (key,) in conn.execute(
                """SELECT DISTINCT event_key FROM quarantine_events
                    WHERE event_time >= %s AND event_time < %s""",
                (since, until),
            )
        }

    query = KEYCLOAK_EVENTS.format(realm=REALM, since=epoch_ms(since), until=epoch_ms(until))
    truth = {key: day for key, day in keycloak_sql(query)}
    fact_count = Counter(key for key, _ in fact)
    fact_day: dict[str, str] = {str(k): str(d) for k, d in fact}

    print(f"# reconcile {args.db} against Keycloak realm {REALM!r}")
    print(f"# events in [{since.isoformat()}, {until.isoformat()})")
    print(f"# at {utc_now().isoformat(timespec='seconds')}; {machine()}")
    print("stream\tday\t" + "\t".join(COLUMNS))
    groups = sorted(
        {(key.split(":")[0], day) for key, day in truth.items()}
        | {(key.split(":")[0], day) for key, day in fact_day.items()}
    )
    totals = Counter[str]()
    for stream, day in groups:
        want = {k for k, d in truth.items() if d == day and k.startswith(stream + ":")}
        got = {k for k, d in fact_day.items() if d == day and k.startswith(stream + ":")}
        line = {
            "keycloak": len(want),
            "loaded": len(got),
            "quarantined": len(want & quarantined),
            "duplicates": sum(fact_count[k] - 1 for k in got),
            "missing": len(want - got - quarantined),
            "extra": len(got - want),
        }
        totals.update(line)
        print("\t".join([stream, day, *(str(line[c]) for c in COLUMNS)]))
    print("\t".join(["total", "", *(str(totals[c]) for c in COLUMNS)]))
    problems = totals["duplicates"] + totals["missing"] + totals["extra"]
    print("RESULT:", "OK" if problems == 0 else f"{problems} problem(s)")
    return 0 if problems == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
