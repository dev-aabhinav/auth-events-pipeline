"""
### auth_events_maintenance

Once a day at 00:30 UTC, three independent tasks:

1. `reconcile_previous_day`: re-extract and reload the whole previous UTC day
   (a backfill run, `reconcile__YYYY-MM-DD`). The load is idempotent, so this
   only inserts events the 15-minute runs missed (very late commits).
2. `health_check`: fails (and alerts) if a watermark is more than an hour
   behind or if any row sits in the default partition.
3. `retention`: deletes raw pages and quarantined events older than
   30 days (ADR 0020).

All logic is in `pipeline/maintenance.py`; this file only wires it up.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from _shared import DEFAULT_ARGS, pipeline_settings
from airflow.sdk import CronTriggerTimetable, dag, get_current_context, task

from pipeline.db import connect
from pipeline.keycloak_client import client_from_settings
from pipeline.maintenance import apply_retention, check_health, previous_day, reconcile_run_id
from pipeline.orchestration import reference_time
from pipeline.run_pipeline import run_pipeline

log = logging.getLogger(__name__)


@dag(
    dag_id="auth_events_maintenance",
    description="Daily: reconcile yesterday, health checks, 30-day retention",
    # A point in time is all this DAG needs (it picks "yesterday" itself), so
    # the trigger timetable is right here; logical_date = the 00:30 trigger time.
    schedule=CronTriggerTimetable("30 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=DEFAULT_ARGS,
    tags=["auth-events", "maintenance"],
    doc_md=__doc__,
)
def auth_events_maintenance() -> None:
    @task
    def reconcile_previous_day() -> dict[str, Any]:
        context = get_current_context()
        # Manual runs in Airflow 3 have no logical date: use the trigger time.
        when = reference_time(context.get("logical_date"), context["dag_run"].run_after)
        day, start, end = previous_day(when)
        settings = pipeline_settings()
        with connect(settings) as conn:
            result = run_pipeline(
                settings,
                conn,
                client_from_settings(settings),
                reconcile_run_id(day),
                start,
                end,
                backfill=True,
            )
        metrics = result.metrics()
        if metrics["rows_inserted"]:
            # Not an error: this is the job working. Worth seeing in the logs,
            # because many late events would mean the overlap is too short.
            log.warning("reconciliation of %s inserted %d late rows", day, metrics["rows_inserted"])
        return {"day": day.isoformat(), **metrics}

    # A stale watermark will not fix itself in minutes, so one retry is enough.
    @task(retries=1)
    def health_check() -> None:
        settings = pipeline_settings()
        with connect(settings) as conn:
            check_health(conn, datetime.now(UTC))

    @task
    def retention() -> dict[str, int]:
        settings = pipeline_settings()
        with connect(settings) as conn:
            deleted = apply_retention(conn, datetime.now(UTC))
        return {
            "raw_events_deleted": deleted.raw_events_deleted,
            "quarantine_events_deleted": deleted.quarantine_events_deleted,
        }

    # Three independent tasks: one failing (and alerting) does not stop the others.
    reconcile_previous_day()
    health_check()
    retention()


auth_events_maintenance()
