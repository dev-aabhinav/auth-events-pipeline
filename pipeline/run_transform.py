"""One transform run: raw pages of a run → staged → validated → clean rows + quarantine.

Reads only from the raw landing table, never from Keycloak, so it can be
re-run at any time for any run still in raw (replay). The clean rows are
returned to the caller; from M4 the load step writes them to the fact table
in the same transaction that moves the watermark.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import pandas as pd
import psycopg

from pipeline.config import Settings
from pipeline.extract import events_from_pages
from pipeline.quarantine import replace_quarantine
from pipeline.raw_landing import read_pages, read_window
from pipeline.streams import STREAMS, Stream
from pipeline.transform import FACT_COLUMNS, finalise, stage_events
from pipeline.validate import ValidationContext, validate


@dataclass(frozen=True)
class StreamTransform:
    stream: Stream
    events: int  # unique events read from raw
    valid: int
    quarantined: int
    rule_counts: dict[str, int] = field(default_factory=dict)
    seconds: float = 0.0


@dataclass(frozen=True)
class TransformResult:
    rows: pd.DataFrame  # clean rows of both streams, FACT_COLUMNS
    streams: list[StreamTransform]


def user_lookup(users: list[dict[str, Any]]) -> dict[str, str]:
    """Keycloak user list (brief representation) → {user id: username}."""
    return {
        u["id"]: u["username"]
        for u in users
        if isinstance(u.get("id"), str) and isinstance(u.get("username"), str)
    }


def run_transform(
    settings: Settings,
    conn: psycopg.Connection[Any],
    run_id: str,
    users: Mapping[str, str],
) -> TransformResult:
    """Transform and validate everything a run landed; store its quarantine (committed)."""
    frames: list[pd.DataFrame] = []
    summaries: list[StreamTransform] = []
    for stream in STREAMS:
        started = time.monotonic()
        window = read_window(conn, run_id, stream)
        if window is None:  # the run landed nothing for this stream
            continue
        pages = read_pages(conn, run_id, stream)
        staged = stage_events(stream, events_from_pages(pages))
        as_of = max(page.fetched_at for page in pages)
        result = validate(staged, ValidationContext(window=window, as_of=as_of))
        with conn.transaction():
            replace_quarantine(conn, run_id, stream, result.quarantined)
        frames.append(
            finalise(
                result.valid,
                realm=settings.keycloak_realm,
                users=users,
                ip_hash_key=settings.ip_hash_key,
                run_id=run_id,
            )
        )
        summaries.append(
            StreamTransform(
                stream=stream,
                events=len(staged),
                valid=len(result.valid),
                quarantined=len(result.quarantined),
                rule_counts=result.rule_counts(),
                seconds=round(time.monotonic() - started, 3),
            )
        )
    rows = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=FACT_COLUMNS)
    return TransformResult(rows=rows, streams=summaries)
