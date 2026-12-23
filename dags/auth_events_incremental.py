"""
### auth_events_incremental

Every 15 minutes: extract the Keycloak user and admin events of the run's data
interval, land them raw, then transform, validate and load them into
`fact_auth_events`, moving the watermark in the same transaction.

- **Schedule:** `*/15 * * * *` UTC with `CronDataIntervalTimetable`, so the run
  for `[10:30, 10:45)` starts at 10:45 and owns exactly that interval.
- **Tasks:** `extract` → `load` → `sync_bigquery`. A retry of `load` reloads
  the same raw pages without calling Keycloak's events API again.
  `sync_bigquery` copies every changed day to BigQuery; it is **skipped** when
  BigQuery is not configured (ADR 0026).
- **Backfill:** `airflow backfill create --dag-id auth_events_incremental
  --from-date ... --to-date ...`; backfill runs ignore the watermark.
- **Manual trigger:** owns the last full 15-minute interval before the
  trigger time (Airflow 3 gives manual runs no data interval); with the param
  `backfill=true` it ignores the watermark.
- **Failure:** 3 retries with exponential backoff, then an alert (log line and
  optional webhook) and a `failed` row in `pipeline_runs`.

All logic is in the `pipeline` package (ADR 0001); this file only wires it up.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from _shared import DEFAULT_ARGS, pipeline_settings
from airflow.sdk import CronDataIntervalTimetable, Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from pipeline.db import connect
from pipeline.keycloak_client import client_from_settings
from pipeline.orchestration import extract_step, is_backfill, load_step, run_interval


@dag(
    dag_id="auth_events_incremental",
    description="Keycloak auth events → PostgreSQL every 15 minutes",
    # Data intervals, not trigger times: Airflow 3's default for a cron string
    # is CronTriggerTimetable, whose runs have start == end (no interval).
    schedule=CronDataIntervalTimetable("*/15 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    # No automatic catch-up over every interval since start_date: when the DAG
    # is switched on after a pause, the first run's window starts at the
    # watermark anyway (gaps refill themselves, ADR 0018). Past ranges are
    # loaded on purpose with `airflow backfill create`.
    catchup=False,
    # One run at a time keeps watermark moves in order and the load simple to
    # reason about. (Loads are serialised by an advisory lock anyway.)
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=DEFAULT_ARGS,
    params={
        "backfill": Param(
            False,
            type="boolean",
            description="Ignore the watermark and read exactly this run's interval.",
        )
    },
    tags=["auth-events", "incremental"],
    doc_md=__doc__,
)
def auth_events_incremental() -> None:
    @task
    def extract() -> dict[str, Any]:
        """Land this interval's raw pages; return counts (XCom stays small)."""
        context = get_current_context()
        dag_run = context["dag_run"]
        # .get: manual runs in Airflow 3 have no data interval (see run_interval).
        start, end = run_interval(
            context.get("data_interval_start"),
            context.get("data_interval_end"),
            dag_run.run_after,
        )
        backfill = is_backfill(dag_run.run_type, context["params"])
        settings = pipeline_settings()
        with connect(settings) as conn:
            return extract_step(
                settings,
                conn,
                client_from_settings(settings),
                context["run_id"],
                start,
                end,
                backfill=backfill,
            )

    @task
    def load(extract_summary: dict[str, Any]) -> dict[str, Any]:
        """Transform + validate + load the run's raw pages; finish the run row."""
        context = get_current_context()
        settings = pipeline_settings()
        with connect(settings) as conn:
            return load_step(
                settings, conn, client_from_settings(settings), context["run_id"], extract_summary
            )

    @task
    def sync_bigquery(load_summary: dict[str, Any]) -> dict[str, Any]:
        """Copy the days that changed to BigQuery (one partition each).

        `load_summary` is not used: taking it makes this task run after load.
        """
        settings = pipeline_settings()
        if not settings.bigquery_enabled:
            # "Skipped" (pink in the UI), not "success": nothing was copied.
            raise AirflowSkipException("BigQuery not configured (BIGQUERY_PROJECT is empty)")
        from pipeline import bigquery_sync as bq

        with connect(settings) as conn:
            result = bq.sync_bigquery(
                settings, conn, bq.client_from_settings(settings), today=datetime.now(UTC).date()
            )
        return result.summary()

    sync_bigquery(load(extract()))


auth_events_incremental()
