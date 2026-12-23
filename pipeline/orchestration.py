"""The pipeline steps as Airflow runs them, written without importing Airflow.

The DAG files (dags/) only read Airflow's context and connections and then
call these functions (ADR 0001: thin DAGs). Keeping Airflow out of this module
means every rule here is unit-tested in CI without installing Airflow:
- which time interval a run owns, and refusing an empty one;
- whether a run is a backfill;
- how Airflow Connections and Variables become a `Settings` object;
- the two task bodies, `extract_step` and `load_step`, including run tracking.

Plain English: Airflow is the alarm clock that tells the clerk "copy the
logbook for 10:30-10:45 now". These functions are the clerk's instructions.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Protocol

import psycopg

from pipeline.config import Settings
from pipeline.run_extract import run_extract
from pipeline.run_pipeline import KeycloakReader, run_load
from pipeline.run_transform import user_lookup
from pipeline.runs import fail_run, finish_run, resume_run, start_run
from pipeline.window import last_full_interval

# Airflow's run_type value for runs created by `airflow backfill create`.
BACKFILL_RUN_TYPE = "backfill"


class ConnectionLike(Protocol):
    """The fields of an Airflow Connection this module reads (airflow.sdk.Connection)."""

    host: str | None
    port: int | None
    login: str | None
    password: str | None
    schema: str | None

    @property
    def extra_dejson(self) -> dict[str, Any]: ...


class EmptyIntervalError(ValueError):
    """The run's data interval has no length (start == end)."""


def plain_utc(value: datetime) -> datetime:
    """`value` in UTC as a plain `datetime.datetime`, not a subclass.

    Airflow gives tasks pendulum DateTime objects (a datetime subclass).
    Subtracting two of them returns a pendulum Interval, and
    `Interval // timedelta(milliseconds=1)` raises AttributeError in pendulum
    3, which broke the first real run (window.to_epoch_ms). Converting once,
    here at the Airflow boundary, keeps every datetime inside the pipeline a
    standard one. Built field by field, so it is exact to the microsecond.
    """
    v = value.astimezone(UTC)
    return datetime(v.year, v.month, v.day, v.hour, v.minute, v.second, v.microsecond, tzinfo=UTC)


def run_interval(
    data_interval_start: datetime | None,
    data_interval_end: datetime | None,
    run_after: datetime,
) -> tuple[datetime, datetime]:
    """The `[start, end)` interval a run owns, as plain UTC datetimes.

    - Scheduled and backfill runs: Airflow's data interval.
    - Manual runs: in Airflow 3 a run triggered by hand has no logical date and
      no data interval (found in M5: `KeyError: 'data_interval_start'`). It
      owns the last full 15-minute interval before it was triggered
      (`run_after`), the same rule the CLI uses without --start/--end.

    An empty interval is refused. Airflow 3's default timetable for a cron
    string (CronTriggerTimetable) gives every run start == end; this DAG must
    use CronDataIntervalTimetable. If someone changes the schedule back, the
    run fails loudly instead of quietly reading a window that ends at its own
    trigger time.
    """
    if data_interval_start is None or data_interval_end is None:
        return last_full_interval(plain_utc(run_after))
    start, end = plain_utc(data_interval_start), plain_utc(data_interval_end)
    if end <= start:
        raise EmptyIntervalError(
            f"data interval [{start.isoformat()}, {end.isoformat()}) is empty: "
            "the DAG must use CronDataIntervalTimetable, not CronTriggerTimetable"
        )
    return start, end


def reference_time(logical_date: datetime | None, run_after: datetime) -> datetime:
    """The time a run is "about": its logical date, or `run_after` for an
    Airflow 3 manual run that has none. Returned as a plain UTC datetime."""
    return plain_utc(logical_date if logical_date is not None else run_after)


def is_backfill(run_type: Any, params: Mapping[str, Any]) -> bool:
    """A run ignores the watermark if Airflow created it as a backfill or if
    someone triggered it with the `backfill` param set to true.

    `run_type` is Airflow's DagRunType (a str enum) or a plain string; reading
    `.value` when present avoids depending on how the enum prints.
    """
    kind = str(getattr(run_type, "value", run_type))
    return kind == BACKFILL_RUN_TYPE or bool(params.get("backfill", False))


def settings_env(
    base: Mapping[str, str],
    keycloak: ConnectionLike,
    warehouse: ConnectionLike,
    ip_hash_key: str,
) -> dict[str, str]:
    """Environment-style settings for `load_settings`, from Airflow objects.

    `base` holds the non-secret tunables (overlap, page size, ...) from the
    container's environment. Secrets and addresses come from two Airflow
    Connections and one Variable and override anything in `base`:

    - keycloak (conn type http): host, port, schema = "http"/"https",
      login = client id, password = client secret, extra {"realm": "demo"}
    - warehouse (conn type postgres): host, port, schema = database name,
      login, password
    """
    scheme = keycloak.schema or "http"
    port = f":{keycloak.port}" if keycloak.port else ""
    env = dict(base)
    env.update(
        {
            "KEYCLOAK_URL": f"{scheme}://{keycloak.host}{port}",
            "KEYCLOAK_REALM": str(keycloak.extra_dejson.get("realm", "demo")),
            "PIPELINE_CLIENT_ID": keycloak.login or "",
            "PIPELINE_CLIENT_SECRET": keycloak.password or "",
            "WAREHOUSE_HOST": warehouse.host or "",
            "WAREHOUSE_PORT": str(warehouse.port or 5432),
            "WAREHOUSE_DB": warehouse.schema or "",
            "WAREHOUSE_USER": warehouse.login or "",
            "WAREHOUSE_PASSWORD": warehouse.password or "",
            "IP_HASH_KEY": ip_hash_key,
        }
    )
    return env


def extract_step(
    settings: Settings,
    conn: psycopg.Connection[Any],
    api: KeycloakReader,
    run_id: str,
    interval_start: datetime,
    interval_end: datetime,
    *,
    backfill: bool,
) -> dict[str, Any]:
    """Airflow task `extract`: record the run as started, extract, land raw pages.

    Returns a small JSON-able summary that Airflow passes to `load` through
    XCom. Events themselves never go through XCom; they are in raw_events.
    """
    attempt = start_run(conn, run_id, interval_start, interval_end, backfill=backfill)
    try:
        extracted = run_extract(
            settings, conn, api, run_id, interval_start, interval_end, backfill=backfill
        )
    except BaseException as error:
        fail_run(conn, run_id, error)
        raise
    return {
        "attempt": attempt,
        "events_extracted": sum(s.events for s in extracted),
        "extract_seconds": round(sum(s.seconds for s in extracted), 3),
        "streams": {s.stream: s.events for s in extracted},
    }


def load_step(
    settings: Settings,
    conn: psycopg.Connection[Any],
    api: KeycloakReader,
    run_id: str,
    extract_summary: Mapping[str, Any],
) -> dict[str, Any]:
    """Airflow task `load`: transform the run's raw pages, load them, finish the run.

    Reads only raw_events (never Keycloak's events), so an Airflow retry of
    this task reloads exactly the same pages with the same result. Returns the
    metrics stored in pipeline_runs.
    """
    resume_run(conn, run_id)
    try:
        started = time.monotonic()
        users = user_lookup(api.list_users())
        lookup_seconds = round(time.monotonic() - started, 3)
        loaded = run_load(settings, conn, run_id, users)
        metrics = loaded.metrics(
            events_extracted=int(extract_summary["events_extracted"]),
            extract_seconds=float(extract_summary["extract_seconds"]),
        )
        metrics["step_seconds"]["user_lookup"] = lookup_seconds
    except BaseException as error:
        fail_run(conn, run_id, error)
        raise
    finish_run(conn, run_id, metrics)
    return metrics
