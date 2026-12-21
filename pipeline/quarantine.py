"""Quarantine: keep every event that failed validation, with the reasons (ADR 0006).

Hostel analogy: the "check later" tray. Each doubtful line is filed with a
note listing everything wrong with it and which shift found it. The tray is
emptied by fixing the cause and replaying, never by throwing lines away.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from pipeline.streams import Stream


def replace_quarantine(
    conn: psycopg.Connection[Any], run_id: str, stream: Stream, quarantined: pd.DataFrame
) -> int:
    """Store a run's quarantined events for one stream, replacing any earlier copy.

    Does not commit (the caller owns the transaction). Running the transform
    of the same run twice therefore leaves exactly one copy of each row, the
    same idempotency rule as raw landing.
    """
    rows = [
        (
            run_id,
            stream,
            record["event_key"],
            list(record["rule_ids"]),
            Jsonb(record["raw"]),
            None if pd.isna(record["event_time"]) else record["event_time"].to_pydatetime(),
        )
        for record in quarantined.to_dict("records")
    ]
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM quarantine_events WHERE run_id = %s AND stream = %s", (run_id, stream)
        )
        cur.executemany(
            """INSERT INTO quarantine_events
                   (run_id, stream, event_key, rule_ids, event, event_time)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            rows,
        )
    return len(rows)
