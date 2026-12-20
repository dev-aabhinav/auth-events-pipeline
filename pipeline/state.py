"""The watermark: per stream, the end of the last window that was fully loaded.

These functions never commit. The caller decides the transaction, because the
whole point (M4) is that the watermark moves in the SAME transaction as the
rows it describes: both are saved, or neither is.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import psycopg

from pipeline.streams import Stream


def get_watermark(conn: psycopg.Connection[Any], stream: Stream) -> datetime | None:
    row = conn.execute(
        "SELECT watermark FROM pipeline_state WHERE stream = %s", (stream,)
    ).fetchone()
    # PostgreSQL returns timestamptz in the session's time zone; normalise to UTC
    # so the window maths never mixes offsets.
    return None if row is None else row[0].astimezone(UTC)


def advance_watermark(
    conn: psycopg.Connection[Any], stream: Stream, new_watermark: datetime, run_id: str
) -> datetime:
    """Move the watermark forward to `new_watermark`, never backwards. Returns the stored value.

    GREATEST makes it safe for backfills: loading an old window must not move
    the bookmark back to the past (that would make the next scheduled run
    re-read days of data).
    """
    row = conn.execute(
        """INSERT INTO pipeline_state AS s (stream, watermark, updated_by_run)
           VALUES (%s, %s, %s)
           ON CONFLICT (stream) DO UPDATE
               SET watermark      = GREATEST(s.watermark, EXCLUDED.watermark),
                   updated_at     = now(),
                   updated_by_run = EXCLUDED.updated_by_run
           RETURNING watermark""",
        (stream, new_watermark, run_id),
    ).fetchone()
    assert row is not None  # RETURNING always gives one row here
    stored: datetime = row[0]
    return stored.astimezone(UTC)
