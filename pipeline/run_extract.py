"""One extract run: for each stream, compute the window, fetch all pages, land them raw.

This is what the Airflow extract task (M5) and the CLI call. It does NOT move
the watermark: only the load step does that, in the same transaction as the
rows it loads (M4). Until then, re-running an extract simply re-reads the
same window, which is safe because the raw pages of a run are replaced and
events are later de-duplicated by event key.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import psycopg

from pipeline.config import Settings
from pipeline.extract import AdminApi, events_from_pages, fetch_window
from pipeline.raw_landing import land_pages
from pipeline.state import get_watermark
from pipeline.streams import STREAMS, Stream
from pipeline.window import ExtractWindow, compute_window


@dataclass(frozen=True)
class StreamExtract:
    stream: Stream
    window: ExtractWindow
    watermark_before: datetime | None
    pages: int
    events: int  # unique events after de-duplication by event key
    seconds: float


def run_extract(
    settings: Settings,
    conn: psycopg.Connection[Any],
    api: AdminApi,
    run_id: str,
    interval_start: datetime,
    interval_end: datetime,
    *,
    backfill: bool = False,
) -> list[StreamExtract]:
    """Extract both streams for one interval and land the raw pages (committed per stream)."""
    results: list[StreamExtract] = []
    for stream in STREAMS:
        started = time.monotonic()
        watermark = get_watermark(conn, stream)
        window = compute_window(
            interval_start,
            interval_end,
            # A backfill re-reads its own interval only; it ignores the watermark.
            None if backfill else watermark,
            timedelta(minutes=settings.extract_overlap_minutes),
            None if backfill else timedelta(hours=settings.extract_initial_lookback_hours),
        )
        pages = fetch_window(api, stream, window, settings.extract_page_size)
        with conn.transaction():
            land_pages(conn, run_id, window, pages)
        results.append(
            StreamExtract(
                stream=stream,
                window=window,
                watermark_before=watermark,
                pages=len(pages),
                events=len(events_from_pages(pages)),
                seconds=round(time.monotonic() - started, 3),
            )
        )
    return results
