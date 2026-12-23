"""Unit tests for pipeline/orchestration.py, alerts.py and maintenance.py (no Airflow, no DB)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

from pipeline.alerts import MAX_ERROR_CHARS, Failure, format_alert, send_alert
from pipeline.config import load_settings
from pipeline.maintenance import previous_day, reconcile_run_id
from pipeline.orchestration import (
    EmptyIntervalError,
    is_backfill,
    plain_utc,
    reference_time,
    run_interval,
    settings_env,
)

IST = timezone(timedelta(hours=5, minutes=30))


class SubclassDateTime(datetime):
    """Stands in for pendulum.DateTime: a datetime subclass with odd arithmetic."""

    def __sub__(self, other: Any) -> Any:
        raise AssertionError("pipeline code must not subtract Airflow's datetime objects")


def test_plain_utc_returns_a_standard_datetime_exactly() -> None:
    value = SubclassDateTime(2026, 12, 23, 13, 0, 0, 123456, tzinfo=IST)
    result = plain_utc(value)
    assert type(result) is datetime
    assert result == datetime(2026, 12, 23, 7, 30, 0, 123456, tzinfo=UTC)
    assert result.tzinfo is UTC


def test_run_interval_converts_and_keeps_the_interval() -> None:
    start = SubclassDateTime(2026, 12, 23, 7, 0, tzinfo=UTC)
    end = SubclassDateTime(2026, 12, 23, 7, 15, tzinfo=UTC)
    s, e = run_interval(start, end, end)
    assert (type(s), type(e)) == (datetime, datetime)
    assert e - s == timedelta(minutes=15)


@pytest.mark.parametrize("minutes", [0, -15])
def test_run_interval_refuses_an_empty_or_reversed_interval(minutes: int) -> None:
    # Airflow 3's default cron timetable gives start == end; that must fail loudly.
    start = datetime(2026, 12, 23, 7, 15, tzinfo=UTC)
    with pytest.raises(EmptyIntervalError, match="CronDataIntervalTimetable"):
        run_interval(start, start + timedelta(minutes=minutes), start)


def test_a_manual_run_without_data_interval_owns_the_last_full_interval() -> None:
    # Airflow 3: a run triggered by hand has no data interval (M5 finding).
    run_after = SubclassDateTime(2026, 12, 23, 8, 18, 17, tzinfo=UTC)
    s, e = run_interval(None, None, run_after)
    assert (type(s), s, e) == (
        datetime,
        datetime(2026, 12, 23, 8, 0, tzinfo=UTC),
        datetime(2026, 12, 23, 8, 15, tzinfo=UTC),
    )


def test_reference_time_prefers_logical_date_then_run_after() -> None:
    logical = datetime(2026, 12, 23, 0, 30, tzinfo=UTC)
    run_after = SubclassDateTime(2026, 12, 23, 8, 16, tzinfo=IST)
    assert reference_time(logical, run_after) == logical
    fallback = reference_time(None, run_after)
    assert type(fallback) is datetime
    assert fallback == datetime(2026, 12, 23, 2, 46, tzinfo=UTC)


class FakeRunType(str):
    """Like Airflow's DagRunType: a str enum member whose .value is the plain string."""

    @property
    def value(self) -> str:
        return str.__str__(self)


@pytest.mark.parametrize(
    ("run_type", "params", "expected"),
    [
        ("scheduled", {}, False),
        ("manual", {"backfill": False}, False),
        ("manual", {"backfill": True}, True),
        ("backfill", {}, True),
        (FakeRunType("backfill"), {}, True),
        (FakeRunType("scheduled"), {"backfill": False}, False),
    ],
)
def test_is_backfill(run_type: Any, params: dict[str, Any], expected: bool) -> None:
    assert is_backfill(run_type, params) is expected


@dataclass
class FakeConnection:
    host: str | None = None
    port: int | None = None
    login: str | None = None
    password: str | None = None
    schema: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def extra_dejson(self) -> dict[str, Any]:
        return self.extra


KEYCLOAK = FakeConnection(
    "keycloak", 8080, "pipeline-extractor", "kc-secret", "http", {"realm": "demo"}
)
WAREHOUSE = FakeConnection("warehouse-db", 5432, "pipeline", "wh-secret", "warehouse")


def test_settings_env_builds_settings_from_connections() -> None:
    base = {"EXTRACT_OVERLAP_MINUTES": "7", "WAREHOUSE_PASSWORD": "stale-value"}
    settings = load_settings(settings_env(base, KEYCLOAK, WAREHOUSE, "hash-key"))
    assert settings.keycloak_url == "http://keycloak:8080"
    assert settings.keycloak_realm == "demo"
    assert (settings.pipeline_client_id, settings.pipeline_client_secret) == (
        "pipeline-extractor",
        "kc-secret",
    )
    assert (settings.warehouse_host, settings.warehouse_port) == ("warehouse-db", 5432)
    assert (settings.warehouse_db, settings.warehouse_user) == ("warehouse", "pipeline")
    # Connection values win over the environment; tunables still come from it.
    assert settings.warehouse_password == "wh-secret"
    assert settings.ip_hash_key == "hash-key"
    assert settings.extract_overlap_minutes == 7


def test_settings_env_defaults_for_optional_connection_fields() -> None:
    keycloak = FakeConnection("kc.example.test", None, "client", "secret")  # no port/schema/extra
    env = settings_env({}, keycloak, WAREHOUSE, "k")
    assert env["KEYCLOAK_URL"] == "http://kc.example.test"
    assert env["KEYCLOAK_REALM"] == "demo"


def test_settings_env_missing_secret_still_fails_in_load_settings() -> None:
    keycloak = FakeConnection("keycloak", 8080, "client", None)  # password not set
    with pytest.raises(Exception, match="PIPELINE_CLIENT_SECRET"):
        load_settings(settings_env({}, keycloak, WAREHOUSE, "k"))


FAILURE = Failure(
    dag_id="auth_events_incremental",
    task_id="load",
    run_id="scheduled__2026-12-23T07:15:00+00:00",
    try_number=4,
    error="OperationalError: connection refused",
    log_url="http://localhost:8081/dags/x/runs/y/tasks/load",
)


def test_format_alert_names_task_run_try_error_and_logs() -> None:
    text = format_alert(FAILURE)
    assert "auth_events_incremental.load" in text
    assert "scheduled__2026-12-23T07:15:00+00:00 (try 4)" in text
    assert "OperationalError: connection refused" in text
    assert text.endswith("logs: http://localhost:8081/dags/x/runs/y/tasks/load")


def test_format_alert_truncates_huge_errors() -> None:
    failure = Failure("d", "t", "r", 1, "x" * 5000)
    error_line = next(
        line for line in format_alert(failure).splitlines() if line.startswith("error")
    )
    assert len(error_line) == len("error: ") + MAX_ERROR_CHARS
    assert error_line.endswith("...")


class FakeResponse:
    def __init__(self, status: int) -> None:
        self.status = status

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise RuntimeError(f"HTTP {self.status} for https://hooks.example.test/SECRET")


class FakePoster:
    def __init__(self, status: int = 200, error: Exception | None = None) -> None:
        self.status, self.error = status, error
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append((url, kwargs))
        if self.error:
            raise self.error
        return FakeResponse(self.status)


def test_send_alert_without_webhook_only_logs(caplog: pytest.LogCaptureFixture) -> None:
    poster = FakePoster()
    with caplog.at_level(logging.ERROR):
        assert send_alert("boom", "", post=poster) is False
    assert poster.calls == []
    assert "ALERT boom" in caplog.text


def test_send_alert_posts_json_text_with_a_timeout() -> None:
    poster = FakePoster()
    assert send_alert("boom", "https://hooks.example.test/SECRET", post=poster) is True
    url, kwargs = poster.calls[0]
    assert url == "https://hooks.example.test/SECRET"
    assert kwargs["json"] == {"text": "boom"}
    assert kwargs["timeout"] > 0


@pytest.mark.parametrize(
    "poster", [FakePoster(status=500), FakePoster(error=ConnectionError("down"))]
)
def test_send_alert_never_raises_and_never_logs_the_url(
    poster: FakePoster, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.ERROR):
        assert send_alert("boom", "https://hooks.example.test/SECRET", post=poster) is False
    assert "alert webhook failed" in caplog.text
    assert "SECRET" not in caplog.text


@pytest.mark.parametrize(
    ("logical", "day"),
    [
        (datetime(2026, 12, 23, 0, 30, tzinfo=UTC), date(2026, 12, 22)),
        # 01:00 in India is still the previous UTC day: 19:30 on Dec 22.
        (datetime(2026, 12, 23, 1, 0, tzinfo=IST), date(2026, 12, 21)),
        (datetime(2027, 1, 1, 0, 30, tzinfo=UTC), date(2026, 12, 31)),  # year boundary
    ],
)
def test_previous_day(logical: datetime, day: date) -> None:
    got_day, start, end = previous_day(SubclassDateTime.fromisoformat(logical.isoformat()))
    assert got_day == day
    assert (type(start), start, end - start) == (
        datetime,
        datetime(day.year, day.month, day.day, tzinfo=UTC),
        timedelta(days=1),
    )
    assert reconcile_run_id(day) == f"reconcile__{day.isoformat()}"
