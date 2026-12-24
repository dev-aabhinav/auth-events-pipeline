"""Which detections in a time range are real attacks, and which are false findings?

    PYTHONPATH=. .venv/bin/python -m bench.m8.detections --from ISO --to ISO \
        --session-log TSV [--db warehouse]

Applies the two suspicious-activity rules exactly as sql/summaries/
suspicious_activity.sql does (same thresholds from pipeline/summaries.py,
user_disabled left out, windows per UTC day), but only to windows that END
inside [from, to), so earlier traffic on the same day can't add findings.

The truth comes from the session log, not from the findings:
- each brute-force scenario's target is the account with the most failed
  logins during that scenario (any error, so a run against a disabled account
  is still listed, as "not flagged");
- each spray scenario's source is the IP with the most failed logins in it.
A finding that is neither is a false finding; it is marked if its peak window
overlaps a spike scenario.
"""

from __future__ import annotations

import argparse
import csv
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from bench.m8.common import machine, settings, utc_now
from pipeline.db import connect
from pipeline.summaries import (
    BRUTE_FORCE_FAILURES,
    BRUTE_FORCE_WINDOW,
    SPRAY_ACCOUNTS,
    SPRAY_WINDOW,
)

FAILURES = """
    SELECT event_date, event_time, ip_hash, username,
           coalesce(user_id, 'unknown:' || username_attempt_hash, 'unknown') AS user_key
      FROM fact_auth_events
     WHERE event_type = 'LOGIN_ERROR' AND error IS DISTINCT FROM 'user_disabled'
       AND event_date BETWEEN (%(a)s::timestamptz - %(w)s::interval)::date AND %(b)s::date
"""

# Per account: the largest number of failures in one window ending in [a, b).
BRUTE_FORCE = f"""
WITH f AS ({FAILURES}),
w AS (
    SELECT user_key, max(username) OVER (PARTITION BY user_key) AS username, event_time,
           count(*) OVER (PARTITION BY event_date, user_key ORDER BY event_time
                          RANGE BETWEEN %(bf)s::interval PRECEDING AND CURRENT ROW) AS n
      FROM f
)
SELECT DISTINCT ON (user_key) user_key, username, n, event_time
  FROM w
 WHERE event_time >= %(a)s AND event_time < %(b)s
 ORDER BY user_key, n DESC, event_time
"""

# Per IP: the most distinct accounts failing in one window ending in [a, b).
SPRAY = f"""
WITH f AS ({FAILURES})
SELECT DISTINCT ON (ip_hash) ip_hash, n, event_time FROM (
    SELECT x.ip_hash, x.event_time, count(DISTINCT y.user_key) AS n
      FROM f x JOIN f y
        ON y.event_date = x.event_date AND y.ip_hash = x.ip_hash
       AND y.event_time BETWEEN x.event_time - %(sw)s::interval AND x.event_time
     WHERE x.ip_hash IS NOT NULL AND x.event_time >= %(a)s AND x.event_time < %(b)s
     GROUP BY x.ip_hash, x.event_time
) s
 ORDER BY ip_hash, n DESC, event_time
"""

# The account (any error) or IP with the most failures during one scenario.
TOP_ACCOUNT = """
SELECT username, count(*), string_agg(DISTINCT error, ',')
  FROM fact_auth_events
 WHERE event_type = 'LOGIN_ERROR' AND event_time >= %s AND event_time < %s
 GROUP BY username ORDER BY count(*) DESC LIMIT 1
"""
TOP_IP = """
SELECT ip_hash, count(*) FROM fact_auth_events
 WHERE event_type = 'LOGIN_ERROR' AND event_time >= %s AND event_time < %s
 GROUP BY ip_hash ORDER BY count(*) DESC LIMIT 1
"""


def scenarios(log: Path) -> list[tuple[str, datetime, datetime]]:
    with log.open() as f:
        rows = [r for r in csv.DictReader(f, delimiter="\t") if r.get("finished_utc")]
    return [
        (r["mode"], datetime.fromisoformat(r["started_utc"]),
         datetime.fromisoformat(r["finished_utc"]) + timedelta(seconds=5))
        for r in rows if r["mode"] in ("spike", "brute-force", "spray")
    ]  # fmt: skip


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=datetime.fromisoformat, required=True)
    parser.add_argument("--to", dest="end", type=datetime.fromisoformat, required=True)
    parser.add_argument("--session-log", type=Path, required=True)
    parser.add_argument("--db", default="warehouse")
    args = parser.parse_args(argv)
    runs = scenarios(args.session_log)
    spikes = [(s, e) for mode, s, e in runs if mode == "spike"]
    params = {"a": args.start, "b": args.end, "w": BRUTE_FORCE_WINDOW,
              "bf": BRUTE_FORCE_WINDOW, "sw": SPRAY_WINDOW}  # fmt: skip

    with connect(settings(args.db)) as conn:
        accounts: list[tuple[Any, ...]] = conn.execute(BRUTE_FORCE, params).fetchall()
        ips: list[tuple[Any, ...]] = conn.execute(SPRAY, params).fetchall()
        attacks: list[tuple[str, datetime, Any, int, str]] = []
        for mode, s, e in runs:
            if mode == "brute-force":
                row = conn.execute(TOP_ACCOUNT, (s, e)).fetchone()
                if row:
                    attacks.append((mode, s, row[0], int(str(row[1])), str(row[2])))
            elif mode == "spray":
                row = conn.execute(TOP_IP, (s, e)).fetchone()
                if row:
                    attacks.append((mode, s, row[0], int(str(row[1])), ""))

    def overlaps_spike(end: datetime, window: timedelta) -> bool:
        return any(s < end and e > end - window for s, e in spikes)

    peaks = {str(r[1]): (int(r[2]), r[3]) for r in accounts}
    ip_peaks = {str(r[0]): (int(r[1]), r[2]) for r in ips}
    print(f"# detections for windows ending in [{args.start.isoformat()}, {args.end.isoformat()})")
    print(f"# rules: brute force >= {BRUTE_FORCE_FAILURES} failures in {BRUTE_FORCE_WINDOW}, "
          f"spray >= {SPRAY_ACCOUNTS} accounts in {SPRAY_WINDOW}, "
          "user_disabled excluded")  # fmt: skip
    print(f"# at {utc_now().isoformat(timespec='seconds')}; {machine()}")
    print("\n## attacks in the session log")
    print("mode\tstarted\ttarget\tfailures\terrors\tpeak_in_rule\tflagged")
    targets, flagged_attacks = set(), 0
    for mode, s, who, n, errors in attacks:
        targets.add(str(who))
        peak = (peaks if mode == "brute-force" else ip_peaks).get(str(who), (0, None))[0]
        limit = BRUTE_FORCE_FAILURES if mode == "brute-force" else SPRAY_ACCOUNTS
        flagged = peak >= limit
        flagged_attacks += flagged
        shown = who if mode == "brute-force" else f"ip {str(who)[:8]}"
        print(f"{mode}\t{s:%H:%M}\t{shown}\t{n}\t{errors or '-'}\t{peak}\t"
              f"{'yes' if flagged else 'no'}")  # fmt: skip

    print("\n## findings (subject, peak, peak window end, overlaps a spike)")
    false_findings = in_spike = 0
    for subject, (n, at), limit, window, kind in [
        *[
            (u, v, BRUTE_FORCE_FAILURES, BRUTE_FORCE_WINDOW, "brute_force")
            for u, v in peaks.items()
        ],
        *[(i, v, SPRAY_ACCOUNTS, SPRAY_WINDOW, "spray") for i, v in ip_peaks.items()],
    ]:
        if n < limit:
            continue
        attack = subject in targets
        spike = overlaps_spike(at, window)
        if not attack:
            false_findings += 1
            in_spike += spike
        shown = subject if kind == "brute_force" else f"ip {subject[:8]}"
        print(f"{kind}\t{shown}\t{n}\t{at.isoformat(timespec='seconds')}\t"
              f"{'attack' if attack else 'FALSE'}\t{'spike' if spike else '-'}")  # fmt: skip

    print(
        f"\nRESULT: attacks flagged {flagged_attacks} of {len(attacks)}; "
        f"false findings {false_findings} ({in_spike} with the peak window overlapping a spike)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
