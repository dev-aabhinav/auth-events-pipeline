"""Extract: read every event of one stream in a window from Keycloak, page by page.

Paging is by time, not by offset (ADR 0015). Keycloak sorts only by time, so
events sharing a millisecond have no defined order and offset paging could skip
or repeat them. Instead:

    cursor = window start
    loop:
        ask for events with time in [cursor, end - 1], oldest first, max N
        if fewer than N came back: done
        t = time of the last event on the page
        ask for ALL events at exactly t (one request, no limit)
        cursor = t + 1

Every response is kept as a `Page` (for the raw landing area). The events of a
window are the union of all pages, de-duplicated by Keycloak's event id:
events at time t appear both on the full page and in the tie request.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

from pipeline.keys import event_key
from pipeline.streams import RESOURCE, Stream
from pipeline.window import ExtractWindow


class AdminApi(Protocol):
    """The one method extract needs; KeycloakClient provides it, tests use a fake."""

    def get_admin(self, resource: str, params: dict[str, str | int]) -> Any: ...


class ExtractError(Exception):
    """Keycloak returned something that breaks an assumption the extractor relies on."""


@dataclass(frozen=True)
class Page:
    """One API response, exactly as received, plus what was asked for."""

    stream: Stream
    kind: Literal["page", "tie"]  # normal page, or "all events in one millisecond"
    number: int  # order within the stream's extraction, starting at 0
    params: dict[str, str | int]
    events: list[dict[str, Any]]
    fetched_at: datetime = field(default_factory=lambda: datetime.now(UTC))


def _get_checked(
    api: AdminApi, stream: Stream, params: dict[str, str | int]
) -> list[dict[str, Any]]:
    """Fetch one page and check Keycloak kept its promises (filter bounds, order, ids)."""
    rows = api.get_admin(RESOURCE[stream], params)
    if not isinstance(rows, list):
        raise ExtractError(f"expected a JSON list from {RESOURCE[stream]}, got {type(rows)}")
    low, high = int(params["dateFrom"]), int(params["dateTo"])
    previous = low
    for row in rows:
        t = row.get("time")
        if not isinstance(t, int) or not low <= t <= high:
            raise ExtractError(f"event outside the requested range {low}..{high}: {row}")
        if t < previous:
            raise ExtractError("events are not in ascending time order")
        previous = t
    return rows


def fetch_window(
    api: AdminApi, stream: Stream, window: ExtractWindow, page_size: int
) -> list[Page]:
    """All pages needed to read every event of `stream` in `window`."""
    if page_size < 1:
        raise ValueError("page_size must be at least 1")
    last_ms = window.end_ms - 1  # Keycloak's dateTo is inclusive; our end is exclusive
    cursor = window.start_ms
    pages: list[Page] = []
    while cursor <= last_ms:
        params: dict[str, str | int] = {
            "dateFrom": cursor,
            "dateTo": last_ms,
            "direction": "asc",
            "first": 0,
            "max": page_size,
        }
        rows = _get_checked(api, stream, params)
        pages.append(Page(stream, "page", len(pages), params, rows))
        if len(rows) < page_size:
            break  # a short page is the last page
        tie_ms = int(rows[-1]["time"])
        tie_params: dict[str, str | int] = {
            "dateFrom": tie_ms,
            "dateTo": tie_ms,
            "direction": "asc",
            "first": 0,
            "max": -1,  # -1 = no limit: every event in that millisecond
        }
        pages.append(
            Page(stream, "tie", len(pages), tie_params, _get_checked(api, stream, tie_params))
        )
        # Strictly increasing cursor: the loop always makes progress.
        cursor = tie_ms + 1
    return pages


def events_from_pages(pages: list[Page]) -> list[dict[str, Any]]:
    """Union of all events in the pages, first occurrence per event key, sorted by (time, key).

    Used both right after extraction and when replaying from the raw landing
    area, so a replay sees exactly the same events.
    """
    unique: dict[str, dict[str, Any]] = {}
    for page in pages:
        for event in page.events:
            # setdefault keeps the first copy; the copy from a tie request is identical.
            unique.setdefault(event_key(page.stream, event), event)
    return [unique[key] for key in sorted(unique, key=lambda k: (unique[k]["time"], k))]
