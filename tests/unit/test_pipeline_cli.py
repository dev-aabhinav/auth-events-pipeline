"""Unit tests for the CLI's default interval (pipeline.window.last_full_interval)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from pipeline.window import last_full_interval


@pytest.mark.parametrize(
    ("now", "start", "end"),
    [
        ("10:52:13", "10:30", "10:45"),
        ("10:45:00", "10:30", "10:45"),
        ("10:44:59", "10:15", "10:30"),
        ("00:03:00", "23:45", "00:00"),  # crosses midnight into the previous day
    ],
)
def test_last_full_interval(now: str, start: str, end: str) -> None:
    day = datetime(2026, 12, 20, tzinfo=UTC)
    t = datetime.combine(day.date(), datetime.strptime(now, "%H:%M:%S").time(), UTC)
    s, e = last_full_interval(t)
    assert (s.strftime("%H:%M"), e.strftime("%H:%M")) == (start, end)
    assert e - s == timedelta(minutes=15)
