"""Unit tests for pipeline.extract: time-based paging, ties, checks, de-duplication.

Data: real Keycloak responses recorded by scripts/record_keycloak_fixtures.py,
served by FakeKeycloak with Keycloak's own filtering rules.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from pipeline.extract import ExtractError, events_from_pages, fetch_window
from pipeline.window import ExtractWindow, from_epoch_ms
from tests.unit.fakes import FakeKeycloak, load_fixture

USER_EVENTS = load_fixture("user_events.json")
ADMIN_EVENTS = load_fixture("admin_events.json")


def _window_over(events: list[dict[str, Any]]) -> ExtractWindow:
    """A window that contains every given event (end is exclusive, hence +1)."""
    return ExtractWindow(
        from_epoch_ms(min(e["time"] for e in events)),
        from_epoch_ms(max(e["time"] for e in events) + 1),
    )


def _ids(events: list[dict[str, Any]]) -> list[str]:
    return [e["id"] for e in events]


def _with_tie_storm(size: int, at_index: int) -> list[dict[str, Any]]:
    """Copy of the fixture where `size` consecutive events share one millisecond."""
    events = copy.deepcopy(USER_EVENTS)
    t = events[at_index]["time"]
    for e in events[at_index : at_index + size]:
        e["time"] = t
    events.sort(key=lambda e: e["time"])
    return events


def _offset_paging(api: FakeKeycloak, window: ExtractWindow, page_size: int) -> list[str]:
    """The naive approach ADR 0015 rejects, kept here only to show why."""
    seen: list[str] = []
    first = 0
    while True:
        page = api.get_admin(
            "events",
            {"dateFrom": window.start_ms, "dateTo": window.end_ms - 1, "direction": "asc",
             "first": first, "max": page_size},
        )  # fmt: skip
        seen += _ids(page)
        if len(page) < page_size:
            return seen
        first += page_size


@pytest.mark.parametrize("page_size", [1, 2, 7, 100, 1000])
def test_every_event_is_read_exactly_once_for_any_page_size(page_size: int) -> None:
    api = FakeKeycloak(USER_EVENTS, shuffle_ties=True)
    pages = fetch_window(api, "user", _window_over(USER_EVENTS), page_size)
    got = _ids(events_from_pages(pages))
    assert sorted(got) == sorted(_ids(USER_EVENTS))
    assert len(got) == len(set(got))


def test_window_bounds_are_start_inclusive_end_exclusive() -> None:
    api = FakeKeycloak(USER_EVENTS)
    first, last = USER_EVENTS[100]["time"], USER_EVENTS[200]["time"]
    window = ExtractWindow(from_epoch_ms(first), from_epoch_ms(last))
    got = events_from_pages(fetch_window(api, "user", window, 50))
    expected = [e for e in USER_EVENTS if first <= e["time"] < last]
    assert sorted(_ids(got)) == sorted(_ids(expected))
    # The exclusive end is sent to Keycloak as end - 1 (its dateTo is inclusive).
    assert api.requests[0][1]["dateTo"] == last - 1


@pytest.mark.parametrize(("storm", "page_size"), [(5, 10), (25, 10), (10, 3), (60, 7)])
def test_ties_across_page_boundaries_are_never_lost_or_repeated(storm: int, page_size: int) -> None:
    events = _with_tie_storm(storm, at_index=95)
    api = FakeKeycloak(events, shuffle_ties=True, seed=3)
    got = events_from_pages(fetch_window(api, "user", _window_over(events), page_size))
    assert sorted(_ids(got)) == sorted(_ids(events))


def test_naive_offset_paging_loses_events_when_ties_reorder() -> None:
    # The reason for ADR 0015: with 25 events in one millisecond, page size 10,
    # and tie order changing between requests, offset paging misses some events
    # and reads others twice. Several seeds are tried; at least one must fail.
    events = _with_tie_storm(25, at_index=95)
    expected = sorted(_ids(events))
    failures = 0
    for seed in range(10):
        naive = _offset_paging(
            FakeKeycloak(events, shuffle_ties=True, seed=seed), _window_over(events), 10
        )
        if sorted(naive) != expected:
            failures += 1
        safe = events_from_pages(
            fetch_window(
                FakeKeycloak(events, shuffle_ties=True, seed=seed), "user", _window_over(events), 10
            )
        )
        assert sorted(_ids(safe)) == expected
    assert failures > 0


def test_a_full_page_triggers_one_tie_request_and_the_cursor_moves_past_it() -> None:
    api = FakeKeycloak(USER_EVENTS)
    pages = fetch_window(api, "user", _window_over(USER_EVENTS[:25]), page_size=10)
    kinds = [p.kind for p in pages]
    assert kinds[:2] == ["page", "tie"]
    tie_ms = pages[0].events[-1]["time"]
    assert pages[1].params == {
        "dateFrom": tie_ms,
        "dateTo": tie_ms,
        "direction": "asc",
        "first": 0,
        "max": -1,
    }
    assert pages[2].params["dateFrom"] == tie_ms + 1
    assert [p.number for p in pages] == list(range(len(pages)))


def test_empty_window_is_one_request_and_no_events() -> None:
    api = FakeKeycloak(USER_EVENTS)
    window = ExtractWindow(from_epoch_ms(1), from_epoch_ms(2))
    pages = fetch_window(api, "user", window, 100)
    assert len(pages) == 1 and pages[0].events == []
    assert events_from_pages(pages) == []


def test_admin_stream_uses_the_admin_events_resource() -> None:
    api = FakeKeycloak(admin_events=ADMIN_EVENTS)
    pages = fetch_window(api, "admin", _window_over(ADMIN_EVENTS), 20)
    assert {r for r, _ in api.requests} == {"admin-events"}
    assert len(events_from_pages(pages)) == len(ADMIN_EVENTS)


def test_page_size_must_be_positive() -> None:
    with pytest.raises(ValueError):
        fetch_window(FakeKeycloak(), "user", _window_over(USER_EVENTS), 0)


class _Misbehaving(FakeKeycloak):
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        super().__init__()
        self.rows = rows

    def get_admin(self, resource: str, params: Any) -> Any:
        return self.rows


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([{"id": "a", "time": 5}], "outside the requested range"),  # before dateFrom
        ([{"id": "a", "time": 50}, {"id": "b", "time": 20}], "ascending"),
        ([{"id": "a"}], "outside the requested range"),  # no time at all
        ({"error": "unexpected"}, "JSON list"),
    ],
)
def test_responses_that_break_the_api_contract_stop_the_extract(rows: Any, message: str) -> None:
    window = ExtractWindow(from_epoch_ms(10), from_epoch_ms(100))
    with pytest.raises(ExtractError, match=message):
        fetch_window(_Misbehaving(rows), "user", window, 100)


def test_events_from_pages_dedupes_by_key_and_sorts_by_time() -> None:
    api = FakeKeycloak(USER_EVENTS)
    pages = fetch_window(api, "user", _window_over(USER_EVENTS[:30]), 5)
    # Full pages and their tie requests overlap, so raw rows > unique events.
    assert sum(len(p.events) for p in pages) > 30
    events = events_from_pages(pages)
    assert len(events) == 30
    assert [e["time"] for e in events] == sorted(e["time"] for e in events)


def test_events_without_id_are_kept_once_by_hash_key() -> None:
    event = {k: v for k, v in USER_EVENTS[0].items() if k != "id"}
    api = FakeKeycloak([event, dict(event)])  # the same id-less event seen twice
    window = _window_over([event])
    pages = fetch_window(api, "user", window, 1)  # forces a page and a tie request
    assert len(events_from_pages(pages)) == 1
