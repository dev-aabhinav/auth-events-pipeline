"""Raw landing area: store every API response unchanged, and read it back for replay.

Hostel analogy: photocopy each page exactly as the guard handed it over,
before rewriting anything neatly. If the rewriting rules change, or a bug is
found, the photocopies are still there.
"""

from __future__ import annotations

from datetime import UTC
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from pipeline.extract import Page
from pipeline.streams import Stream
from pipeline.window import ExtractWindow


def land_pages(
    conn: psycopg.Connection[Any], run_id: str, window: ExtractWindow, pages: list[Page]
) -> int:
    """Insert the pages of one run (one stream). Does not commit. Returns rows inserted.

    Re-running the same run_id (an Airflow retry) first deletes what that run
    landed before for these streams, so a retry never leaves two copies.
    """
    streams = sorted({page.stream for page in pages})
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM raw_events WHERE run_id = %s AND stream = ANY(%s)", (run_id, streams)
        )
        cur.executemany(
            """INSERT INTO raw_events (run_id, stream, window_start, window_end, page_kind,
                   page_number, request_params, event_count, payload, fetched_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            [
                (
                    run_id,
                    page.stream,
                    window.start,
                    window.end,
                    page.kind,
                    page.number,
                    Jsonb(page.params),
                    len(page.events),
                    Jsonb(page.events),
                    page.fetched_at,
                )
                for page in pages
            ],
        )
    return len(pages)


def read_pages(conn: psycopg.Connection[Any], run_id: str, stream: Stream) -> list[Page]:
    """The pages a run landed for a stream, in their original order (for replay)."""
    rows = conn.execute(
        """SELECT page_kind, page_number, request_params, payload, fetched_at
             FROM raw_events
            WHERE run_id = %s AND stream = %s
            ORDER BY page_number""",
        (run_id, stream),
    ).fetchall()
    return [Page(stream, kind, number, params, payload, fetched_at)
            for kind, number, params, payload, fetched_at in rows]  # fmt: skip


def read_window(conn: psycopg.Connection[Any], run_id: str, stream: Stream) -> ExtractWindow | None:
    """The extract window a run used for a stream, or None if it landed nothing."""
    row = conn.execute(
        "SELECT window_start, window_end FROM raw_events WHERE run_id = %s AND stream = %s LIMIT 1",
        (run_id, stream),
    ).fetchone()
    if row is None:
        return None
    # timestamptz comes back in the session's time zone; the pipeline works in UTC.
    return ExtractWindow(row[0].astimezone(UTC), row[1].astimezone(UTC))
