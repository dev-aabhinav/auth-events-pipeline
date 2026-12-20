"""Unit tests for pipeline.window: watermark + overlap -> extract window."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from pipeline.window import compute_window, from_epoch_ms, to_epoch_ms

T = datetime(2026, 12, 20, 10, 30, tzinfo=UTC)
END = T + timedelta(minutes=15)
OVERLAP = timedelta(minutes=10)


def test_normal_run_reads_its_interval_plus_the_overlap() -> None:
    w = compute_window(T, END, watermark=T, overlap=OVERLAP)
    assert (w.start, w.end) == (T - OVERLAP, END)


def test_after_a_failed_run_the_window_starts_at_the_older_watermark() -> None:
    stale = T - timedelta(minutes=45)  # three intervals were never loaded
    w = compute_window(T, END, watermark=stale, overlap=OVERLAP)
    assert w.start == stale - OVERLAP


def test_backfill_of_an_old_interval_ignores_a_newer_watermark() -> None:
    newer = T + timedelta(days=2)
    w = compute_window(T, END, watermark=newer, overlap=OVERLAP)
    assert w.start == T - OVERLAP


def test_first_run_uses_the_initial_lookback() -> None:
    w = compute_window(T, END, None, OVERLAP, initial_lookback=timedelta(hours=24))
    assert w.start == END - timedelta(hours=24) - OVERLAP


def test_first_run_without_lookback_reads_only_its_interval() -> None:
    w = compute_window(T, END, None, OVERLAP)
    assert w.start == T - OVERLAP


def test_zero_overlap_is_allowed() -> None:
    assert compute_window(T, END, T, timedelta(0)).start == T


@pytest.mark.parametrize(
    ("start", "end", "watermark", "overlap", "message"),
    [
        (T.replace(tzinfo=None), END, None, OVERLAP, "timezone-aware UTC"),
        (T, END, T.replace(tzinfo=None), OVERLAP, "timezone-aware UTC"),
        (T.astimezone(timezone(timedelta(hours=5, minutes=30))), END, None, OVERLAP, "UTC"),
        (END, T, None, OVERLAP, "empty interval"),
        (T, T, None, OVERLAP, "empty interval"),
        (T, END, None, -OVERLAP, "negative"),
    ],
)
def test_invalid_inputs_are_rejected(
    start: datetime, end: datetime, watermark: datetime | None, overlap: timedelta, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        compute_window(start, end, watermark, overlap)


def test_epoch_ms_round_trip_is_exact() -> None:
    value = datetime(2026, 12, 20, 10, 30, 0, 123000, tzinfo=UTC)
    assert to_epoch_ms(value) == 1797762600123
    assert from_epoch_ms(1797762600123) == value
    w = compute_window(T, END, T, OVERLAP)
    assert w.end_ms - w.start_ms == 25 * 60 * 1000
