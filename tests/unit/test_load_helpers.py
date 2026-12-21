"""Pure parts of the load (no database): row conversion, the upsert statement, partition names.

The behaviour against PostgreSQL (counts, crashes, partitions) is covered by
tests/integration/test_load.py.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import pandas as pd
from psycopg.types.json import Jsonb

from pipeline.load import CONTENT_COLUMNS, _upsert_statement, rows_for_copy
from pipeline.partitions import partition_name
from pipeline.transform import FACT_COLUMNS, finalise, stage_events
from tests.unit import events as ev


def frame() -> pd.DataFrame:
    staged = stage_events("user", [ev.login(1), ev.user_not_found(2)])
    return finalise(staged, realm="demo", users=ev.USERS, ip_hash_key="k", run_id="r1")


def test_rows_are_plain_python_values_in_fact_column_order() -> None:
    first, second = rows_for_copy(frame())
    assert len(first) == len(FACT_COLUMNS)
    values = dict(zip(FACT_COLUMNS, first, strict=True))
    assert values["event_date"] == date(2026, 12, 20)
    assert isinstance(values["event_time"], datetime)
    assert values["event_time"].tzinfo == UTC
    assert isinstance(values["details"], Jsonb)
    # pandas NA must become SQL NULL (None), never the text "<NA>" or NaN.
    assert dict(zip(FACT_COLUMNS, second, strict=True))["user_id"] is None
    assert values["username_attempt_hash"] is None


def test_content_columns_exclude_keys_and_bookkeeping() -> None:
    assert "event_key" not in CONTENT_COLUMNS and "event_date" not in CONTENT_COLUMNS
    assert "run_id" not in CONTENT_COLUMNS  # a re-read by another run is not a change
    assert set(CONTENT_COLUMNS) | {"event_key", "event_date", "run_id"} == set(FACT_COLUMNS)


def test_upsert_updates_only_changed_rows_and_never_erases_a_username() -> None:
    text = _upsert_statement().as_string(None)
    assert "ON CONFLICT (event_date, event_key) DO UPDATE" in text
    assert "IS DISTINCT FROM" in text
    assert '"username" = COALESCE(EXCLUDED.username, f.username)' in text
    # Every content column is compared.
    where = text.split("WHERE", 1)[1]
    for column in CONTENT_COLUMNS:
        assert f'f."{column}"' in where


def test_partition_names_sort_by_day() -> None:
    assert partition_name(date(2026, 12, 9)) == "fact_auth_events_p20261209"
    names = [partition_name(date(2026, m, d)) for m, d in [(12, 21), (1, 2), (12, 9)]]
    assert sorted(names) == [
        "fact_auth_events_p20260102",
        "fact_auth_events_p20261209",
        "fact_auth_events_p20261221",
    ]
