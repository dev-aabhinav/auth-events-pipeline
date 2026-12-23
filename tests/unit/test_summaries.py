"""Unit tests for pipeline/summaries.py (no database; the SQL is tested in integration)."""

from __future__ import annotations

from datetime import date

import pytest

from pipeline import summaries as su


def test_lookback_is_three_days_ending_with_the_day() -> None:
    assert su.lookback(date(2026, 12, 23)) == (date(2026, 12, 21), date(2026, 12, 23))
    assert su.lookback(date(2026, 3, 1), days=3) == (date(2026, 2, 27), date(2026, 3, 1))
    assert su.lookback(date(2026, 12, 23), days=1) == (date(2026, 12, 23), date(2026, 12, 23))
    with pytest.raises(ValueError):
        su.lookback(date(2026, 12, 23), days=0)


def test_every_summary_table_has_its_sql_and_filters_on_the_days() -> None:
    for table in su.TABLES:
        text = su.summary_sql(table)
        assert f"INSERT INTO {table}" in text
        # The DELETE in rebuild_summaries removes exactly these days; the
        # INSERT must not write any other day, or rows would pile up.
        assert "event_date BETWEEN %(first_day)s AND %(last_day)s" in text


def test_unknown_table_is_refused() -> None:
    with pytest.raises(ValueError):
        su.summary_sql("fact_auth_events")


def test_rebuild_refuses_a_reversed_range() -> None:
    with pytest.raises(ValueError):
        su.rebuild_summaries(None, date(2026, 12, 23), date(2026, 12, 22))  # type: ignore[arg-type]


def test_thresholds_sit_above_normal_behaviour() -> None:
    # The simulator's normal visits give up after at most 3 wrong passwords.
    assert su.BRUTE_FORCE_FAILURES > 3
    assert su.SPRAY_ACCOUNTS > 1
