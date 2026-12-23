"""The watermark: per stream, the end of the last window that was fully loaded.

These functions don't open or commit a transaction. Call `advance_watermark`
inside the caller's `with conn.transaction():` block, because the whole point
is that the watermark moves in the SAME transaction as the rows it describes:
both are saved, or neither is (pipeline/load.py, commit_load). Connections are
in autocommit mode (ADR 0023), so a call outside such a block commits at once.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import psycopg

from pipeline.streams import Stream
from pipeline.window import ExtractWindow


def get_watermark(conn: psycopg.Connection[Any], stream: Stream) -> datetime | None:
    row = conn.execute(
        "SELECT watermark FROM pipeline_state WHERE stream = %s", (stream,)
    ).fetchone()
    # PostgreSQL returns timestamptz in the session's time zone; normalise to UTC
    # so the window maths never mixes offsets.
    return None if row is None else row[0].astimezone(UTC)


def advance_watermark(
    conn: psycopg.Connection[Any], stream: Stream, window: ExtractWindow, run_id: str
) -> datetime:
    """Move the watermark to `window.end` if that is safe. Returns the stored value.

    The watermark promises "every event before it is loaded". Two rules keep
    that promise when a window is loaded:

    1. Never backwards (GREATEST): loading an old window must not move the
       bookmark back to the past (the next run would re-read days of data).
    2. Never across a gap (M5 fix): the window must start at or before the
       current watermark. A backfill of [Dec 22, Dec 23) while the watermark
       is Dec 21 11:00 must NOT move it to Dec 23: Dec 21 11:00-24:00 was never
       loaded, and the next scheduled run would skip it for ever. Found when
       the daily reconciliation ran before the 15-minute runs had caught up.

    Scheduled windows always start at `min(watermark, interval start) -
    overlap`, so they always satisfy rule 2. With no watermark yet, the first
    loaded window sets it. `updated_by_run` changes only when the value moves.
    """
    row = conn.execute(
        """INSERT INTO pipeline_state AS s (stream, watermark, updated_by_run)
           VALUES (%(stream)s, %(end)s, %(run_id)s)
           ON CONFLICT (stream) DO UPDATE
               SET watermark      = EXCLUDED.watermark,
                   updated_at     = now(),
                   updated_by_run = EXCLUDED.updated_by_run
             WHERE EXCLUDED.watermark > s.watermark   -- rule 1: forward only
               AND %(start)s <= s.watermark           -- rule 2: no gap
           RETURNING watermark""",
        {"stream": stream, "start": window.start, "end": window.end, "run_id": run_id},
    ).fetchone()
    if row is None:
        # The WHERE clause kept the old value (RETURNING gives no row then).
        current = get_watermark(conn, stream)
        assert current is not None  # ON CONFLICT means a row exists
        return current
    stored: datetime = row[0]
    return stored.astimezone(UTC)
