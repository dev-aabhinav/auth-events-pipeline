"""Unit tests for the BigQuery copy (M6): no network, no Google account.

The real google-cloud-bigquery objects (schema, job configs, tables) are built
and checked through their API form (`to_api_repr()`), which is what the
client would send to BigQuery. The client itself is FakeBigQuery.
"""

from __future__ import annotations

import io
import json
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

from pipeline import bigquery_sync as bq
from pipeline.config import ConfigError, load_settings
from pipeline.transform import FACT_COLUMNS
from tests.unit.fakes import FakeBigQuery

SECRETS = {"PIPELINE_CLIENT_SECRET": "s", "WAREHOUSE_PASSWORD": "p", "IP_HASH_KEY": "k"}
BASE_ENV = {
    **SECRETS,
    "BIGQUERY_PROJECT": "demo-project-123",
    "GOOGLE_APPLICATION_CREDENTIALS": "/k.json",
}


def settings(**env: str) -> Any:
    return load_settings({**BASE_ENV, **env})


def row(**changes: Any) -> dict[str, Any]:
    base: dict[str, Any] = {c: None for c in bq.EXPORT_COLUMNS}
    base.update(
        event_key="user:e1",
        stream="user",
        event_id="e1",
        event_time=datetime(2026, 12, 22, 10, 0, 0, 123456, tzinfo=UTC),
        event_date=date(2026, 12, 22),
        realm="demo",
        realm_id="r1",
        event_type="LOGIN",
        category="success",
        details={"b": 2, "a": "x"},
        run_id="run-1",
        loaded_at=datetime(2026, 12, 22, 10, 15, tzinfo=UTC),
        updated_at=datetime(2026, 12, 22, 10, 15, tzinfo=UTC),
    )
    base.update(changes)
    return base


# --- settings and names ----------------------------------------------------


def test_bigquery_settings_defaults_and_validation() -> None:
    s = settings()
    assert s.bigquery_enabled
    assert (s.bigquery_dataset, s.bigquery_location) == ("auth_events", "US")
    assert s.bigquery_sync_lookback_days == 30
    assert s.bigquery_max_bytes_billed == 100 * 1024**2
    assert not load_settings({**SECRETS, "BIGQUERY_PROJECT": "demo-project-123"}).bigquery_enabled
    with pytest.raises(ConfigError):
        settings(BIGQUERY_SYNC_LOOKBACK_DAYS="0")
    with pytest.raises(ConfigError):  # below 10 MiB: BigQuery bills at least 10 MB per query
        settings(BIGQUERY_MAX_BYTES_BILLED="1000")


def test_target_table_is_validated_before_it_reaches_sql() -> None:
    assert bq.target_table(settings()) == "demo-project-123.auth_events.fact_auth_events"
    for env in (
        {"BIGQUERY_PROJECT": "Demo"},  # upper case not allowed
        {"BIGQUERY_PROJECT": "abc"},  # too short
        {"BIGQUERY_PROJECT": "demo-project-123`; DROP TABLE x; --"},
        {"BIGQUERY_DATASET": "auth-events"},  # hyphen not allowed in datasets
        {"BIGQUERY_DATASET": "a.b"},
    ):
        with pytest.raises(ValueError):
            bq.target_table(settings(**env))


# --- schema and table ------------------------------------------------------


def test_schema_has_every_fact_column_in_order_with_types() -> None:
    names = [f.name for f in bq.SCHEMA]
    assert names == [*FACT_COLUMNS, "loaded_at", "updated_at"]
    types = {f.name: f.field_type for f in bq.SCHEMA}
    assert types["event_date"] == "DATE"
    assert types["event_time"] == types["updated_at"] == "TIMESTAMP"
    assert types["details"] == "STRING"  # JSON text, ADR 0026
    modes = {f.name: f.mode for f in bq.SCHEMA}
    assert modes["event_key"] == modes["event_time"] == "REQUIRED"
    assert modes["username"] == modes["ip_hash"] == "NULLABLE"


def test_ensure_table_creates_a_partitioned_clustered_table_that_needs_a_date_filter() -> None:
    fake = FakeBigQuery()
    table_id = bq.ensure_table(fake, settings(BIGQUERY_LOCATION="EU"))
    assert fake.datasets[0].location == "EU"
    api = fake.tables[table_id].to_api_repr()
    assert api["timePartitioning"] == {"type": "DAY", "field": "event_date"}
    assert api["clustering"] == {"fields": ["realm", "event_type"]}
    assert api["requirePartitionFilter"] is True
    assert len(api["schema"]["fields"]) == len(bq.EXPORT_COLUMNS)


# --- serialisation ---------------------------------------------------------


def test_ndjson_uses_bigquery_formats() -> None:
    plus_two = timezone(timedelta(hours=2))
    line = bq.to_ndjson(
        [row(event_time=datetime(2026, 12, 22, 12, 0, 0, 5, tzinfo=plus_two), username="Zoë")]
    )
    assert line.endswith(b"\n") and line.count(b"\n") == 1
    data = json.loads(line)
    assert list(data) == list(bq.EXPORT_COLUMNS)  # every column, schema order
    assert data["event_time"] == "2026-12-22 10:00:00.000005"  # converted to UTC
    assert data["event_date"] == "2026-12-22"
    assert data["details"] == '{"a":"x","b":2}'  # JSON text, keys sorted
    assert data["username"] == "Zoë"  # UTF-8, not escaped
    assert data["ip_hash"] is None  # NULL stays null


def test_ndjson_of_no_rows_is_empty() -> None:
    assert bq.to_ndjson([]) == b""


def test_load_job_replaces_the_partition_and_rejects_bad_rows() -> None:
    api = bq.load_job_config().to_api_repr()["load"]
    assert api["writeDisposition"] == "WRITE_TRUNCATE"
    assert api["sourceFormat"] == "NEWLINE_DELIMITED_JSON"
    assert api["maxBadRecords"] == 0
    assert [f["name"] for f in api["schema"]["fields"]] == list(bq.EXPORT_COLUMNS)


# --- load_day --------------------------------------------------------------


def copy_of(rows: list[dict[str, Any]], day: date = date(2026, 12, 22)) -> bq.DayCopy:
    return bq.DayCopy(day=day, rows=rows, fingerprint="fp")


def test_load_day_writes_to_the_day_partition() -> None:
    fake = FakeBigQuery()
    job_id = bq.load_day(fake, "p.d.t", copy_of([row(), row(event_key="user:e2")]))
    assert job_id == "job-1"
    assert list(fake.partitions) == ["p.d.t$20261222"]
    assert [r["event_key"] for r in fake.partitions["p.d.t$20261222"]] == ["user:e1", "user:e2"]


def test_load_day_twice_still_holds_one_copy() -> None:
    fake = FakeBigQuery()
    for _ in range(2):
        bq.load_day(fake, "p.d.t", copy_of([row()]))
    assert len(fake.partitions["p.d.t$20261222"]) == 1


def test_load_day_raises_when_the_job_fails() -> None:
    fake = FakeBigQuery()
    fake.fail_days = {"20261222"}
    with pytest.raises(RuntimeError, match="failed"):
        bq.load_day(fake, "p.d.t", copy_of([row()]))


def test_load_day_raises_when_bigquery_wrote_a_different_row_count() -> None:
    fake = FakeBigQuery()
    fake.wrong_count = True
    with pytest.raises(RuntimeError, match="wrote 1 rows, expected 2"):
        bq.load_day(fake, "p.d.t", copy_of([row(), row(event_key="user:e2")]))


# --- queries ---------------------------------------------------------------


def test_daily_counts_sql_filters_on_the_partition_column() -> None:
    text = bq.daily_counts_sql("p.d.t")
    assert "FROM `p.d.t`" in text
    assert "event_date BETWEEN @start_date AND @end_date" in text
    assert "{table}" not in text


def test_summary_counts_days_and_rows() -> None:
    result = bq.SyncResult("p.d.t", days=[{"day": "2026-12-22", "rows": 3, "job_id": "j"}] * 2)
    summary = result.summary()
    assert (summary["days_copied"], summary["rows_copied"]) == (2, 6)
    json.dumps(summary)  # XCom must be JSON-able


def test_fake_reads_the_payload_like_a_file() -> None:
    # Guards the fake itself: it parses exactly what to_ndjson produced.
    fake = FakeBigQuery()
    fake.load_table_from_file(
        io.BytesIO(bq.to_ndjson([row()])), "p.d.t$20261222", job_config=bq.load_job_config()
    )
    assert fake.partitions["p.d.t$20261222"][0]["event_key"] == "user:e1"
