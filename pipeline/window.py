"""Which time window an extract run reads: the watermark and the overlap window.

Hostel analogy: the clerk's bookmark says "copied up to 10:45" (the
watermark). Before copying new lines, the clerk re-reads the last 10 minutes
before the bookmark, in case the guard wrote a line late (the overlap).

Rules (ADR 0017):
- A run owns an interval [interval_start, interval_end), e.g. an Airflow data
  interval [10:30, 10:45).
- It reads from min(watermark, interval_start) - overlap up to interval_end.
  * Normal run: watermark == interval_start, so it reads [10:20, 10:45).
  * A previous run failed, watermark is older: the window starts at the
    watermark, so the gap is filled automatically.
  * Backfill of an old interval: watermark is newer than the interval, so
    the window starts at interval_start, not at the watermark.
  * Very first run (no watermark): if `initial_lookback` is given, read that
    far back from interval_end, so history from before the pipeline existed is
    picked up once. Backfills pass no lookback: they read only their interval.
- All times are timezone-aware UTC. Naive datetimes are rejected because a
  naive "10:45" could mean any time zone.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


@dataclass(frozen=True)
class ExtractWindow:
    """Half-open time window [start, end): start included, end excluded."""

    start: datetime
    end: datetime

    @property
    def start_ms(self) -> int:
        return to_epoch_ms(self.start)

    @property
    def end_ms(self) -> int:
        """Exclusive end in epoch milliseconds."""
        return to_epoch_ms(self.end)


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be a timezone-aware UTC datetime, got {value!r}")


def to_epoch_ms(value: datetime) -> int:
    """UTC datetime -> integer milliseconds since 1970-01-01T00:00:00Z (Keycloak's format)."""
    _require_utc("value", value)
    # timedelta arithmetic is exact; float timestamp() could round 1 ms off.
    return (value - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)


def from_epoch_ms(ms: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)


def compute_window(
    interval_start: datetime,
    interval_end: datetime,
    watermark: datetime | None,
    overlap: timedelta,
    initial_lookback: timedelta | None = None,
) -> ExtractWindow:
    """The window to extract for one run. See the module docstring for the rules."""
    _require_utc("interval_start", interval_start)
    _require_utc("interval_end", interval_end)
    if interval_end <= interval_start:
        raise ValueError(f"empty interval: {interval_start} .. {interval_end}")
    if overlap < timedelta(0):
        raise ValueError("overlap must not be negative")
    base = interval_start
    if watermark is not None:
        _require_utc("watermark", watermark)
        base = min(watermark, interval_start)
    elif initial_lookback is not None:
        base = min(interval_start, interval_end - initial_lookback)
    return ExtractWindow(start=base - overlap, end=interval_end)


# The schedule's interval length: Airflow DAG 1 runs every 15 minutes.
INTERVAL = timedelta(minutes=15)


def last_full_interval(now: datetime) -> tuple[datetime, datetime]:
    """The most recent complete 15-minute interval before `now` (UTC).

    Used by the CLI when no --start/--end is given, and by Airflow manual runs,
    which in Airflow 3 have no data interval of their own.
    """
    floored = now.replace(minute=now.minute - now.minute % 15, second=0, microsecond=0)
    return floored - INTERVAL, floored
