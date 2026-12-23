"""M6 functional run: the live warehouse's rows, synced into FakeBigQuery.

No Google account is involved. This checks the PostgreSQL side of the sync on
real data: change detection, snapshot export, NDJSON, per-day counts.

    set -a; . ./.env; set +a
    export WAREHOUSE_HOST=localhost WAREHOUSE_PORT=5433 PYTHONPATH=$PWD
    python bench/results/2026-12-23-m6-bigquery/fake_sync.py
"""

import json
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime

from pipeline import bigquery_sync as bq
from pipeline.config import load_settings
from pipeline.db import connect
from tests.unit.fakes import FakeBigQuery

settings = replace(
    load_settings(), bigquery_project="demo-project-123", google_application_credentials="/unused"
)
today = datetime.now(UTC).date()
fake = FakeBigQuery()
with connect(settings) as conn:
    for label in ("first sync", "second sync (nothing changed)"):
        r = bq.sync_bigquery(settings, conn, fake, today=today).summary()
        print(label, json.dumps({k: r[k] for k in ("days_copied", "rows_copied", "seconds")}))
    pg = dict(conn.execute("select event_date::text, count(*) from fact_auth_events group by 1"))
    copied = {}
    for destination, rows in fake.partitions.items():
        d = destination.split("$")[1]
        copied[f"{d[:4]}-{d[4:6]}-{d[6:]}"] = len(rows)
    per_day = {d: [pg[d], copied.get(d)] for d in sorted(pg)}
    print("per day postgres vs fake bigquery:", json.dumps(per_day))
    print("all days match:", pg == copied, "| total rows", sum(pg.values()), sum(copied.values()))
    keys = Counter(r["event_key"] for rows in fake.partitions.values() for r in rows)
    print("duplicate keys in copy:", sum(1 for v in keys.values() if v > 1))
    size = sum(
        len(json.dumps(r, ensure_ascii=False).encode()) + 1
        for rows in fake.partitions.values()
        for r in rows
    )
    print("NDJSON payload bytes, all days:", size)
    conn.execute("TRUNCATE bigquery_sync_state")  # fake target: leave no state behind
    left = conn.execute("select count(*) from bigquery_sync_state").fetchone()
    print("bigquery_sync_state reset:", left[0] if left else None)
