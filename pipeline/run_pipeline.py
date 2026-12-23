"""A whole pipeline run: extract → transform → load, recorded in pipeline_runs.

`run_load` is the second half on its own: transform what a run landed in raw
and load it. It reads only from raw, so it can be repeated (Airflow retry) or
replayed (after a transform fix) any number of times with the same result.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

import psycopg

from pipeline.config import Settings
from pipeline.extract import AdminApi
from pipeline.load import Fault, LoadCounts, _no_fault, commit_load
from pipeline.raw_landing import read_window
from pipeline.run_extract import StreamExtract, run_extract
from pipeline.run_transform import StreamTransform, run_transform, user_lookup
from pipeline.runs import fail_run, finish_run, start_run
from pipeline.streams import STREAMS, Stream
from pipeline.window import ExtractWindow


class KeycloakReader(AdminApi, Protocol):
    """What a full run needs from Keycloak: events (AdminApi) and the user list."""

    def list_users(self, page_size: int = 100) -> list[dict[str, Any]]: ...


class NothingLandedError(RuntimeError):
    """`load` was asked for a run id that has no raw pages."""


@dataclass(frozen=True)
class LoadResult:
    streams: list[StreamTransform]
    counts: LoadCounts
    watermarks: dict[str, str]
    seconds: dict[str, float] = field(default_factory=dict)

    @property
    def quarantined(self) -> int:
        return sum(s.quarantined for s in self.streams)

    def metrics(self, events_extracted: int, extract_seconds: float) -> dict[str, Any]:
        """The values stored in pipeline_runs, given what the extract step reported."""
        return {
            "events_extracted": events_extracted,
            "rows_inserted": self.counts.inserted,
            "rows_updated": self.counts.updated,
            "rows_unchanged": self.counts.unchanged,
            "rows_quarantined": self.quarantined,
            "watermarks": self.watermarks,
            "step_seconds": {"extract": extract_seconds, **self.seconds},
        }


@dataclass(frozen=True)
class PipelineResult:
    run_id: str
    attempt: int
    extract: list[StreamExtract]
    load: LoadResult

    def metrics(self) -> dict[str, Any]:
        """The values stored in pipeline_runs for this run."""
        return self.load.metrics(
            events_extracted=sum(s.events for s in self.extract),
            extract_seconds=round(sum(s.seconds for s in self.extract), 3),
        )


def run_load(
    settings: Settings,
    conn: psycopg.Connection[Any],
    run_id: str,
    users: dict[str, str],
    fault: Fault = _no_fault,
) -> LoadResult:
    """Transform a run's raw pages and load them, moving the watermarks atomically."""
    windows: dict[Stream, ExtractWindow] = {}
    for stream in STREAMS:
        window = read_window(conn, run_id, stream)
        if window is not None:
            windows[stream] = window
    if not windows:
        raise NothingLandedError(f"no raw pages for run {run_id!r}: run extract first")
    started = time.monotonic()
    transformed = run_transform(settings, conn, run_id, users)
    transform_seconds = round(time.monotonic() - started, 3)
    started = time.monotonic()
    counts, watermarks = commit_load(conn, run_id, transformed.rows, windows, fault)
    return LoadResult(
        streams=transformed.streams,
        counts=counts,
        watermarks=watermarks,
        seconds={"transform": transform_seconds, "load": round(time.monotonic() - started, 3)},
    )


def run_pipeline(
    settings: Settings,
    conn: psycopg.Connection[Any],
    api: KeycloakReader,
    run_id: str,
    interval_start: datetime,
    interval_end: datetime,
    *,
    backfill: bool = False,
    fault: Fault = _no_fault,
) -> PipelineResult:
    """Extract, transform and load one interval; record the outcome in pipeline_runs.

    On any error the run is marked failed (with the error) and the error is
    re-raised, so the caller (Airflow from M5) sees the failure and retries.
    """
    attempt = start_run(conn, run_id, interval_start, interval_end, backfill=backfill)
    try:
        extracted = run_extract(
            settings, conn, api, run_id, interval_start, interval_end, backfill=backfill
        )
        users = user_lookup(api.list_users())
        loaded = run_load(settings, conn, run_id, users, fault)
    except BaseException as error:
        # BaseException: also record KeyboardInterrupt / task kills that Python sees.
        fail_run(conn, run_id, error)
        raise
    result = PipelineResult(run_id=run_id, attempt=attempt, extract=extracted, load=loaded)
    finish_run(conn, run_id, result.metrics())
    return result
