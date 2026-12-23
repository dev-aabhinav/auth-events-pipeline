"""
### auth_events_daily_summary
Every hour at :07 UTC, rebuild the **daily** summary tables and
`suspicious_activity` for the last 3 days (today, yesterday, the day before),
from `fact_auth_events`:

- `summary_logins_hourly`: logins, failures, tokens, logouts per UTC hour
- `summary_user_failures_daily`: per user: logins, failures, failure rate
- `summary_admin_actions_daily`: admin changes per actor and action
- `suspicious_activity`: brute force on one account, password spray from one IP

Why hourly when the tables are daily: today's report fills in during the day
(the dashboard shows it), and each run rewrites the same 3 days, so late
events and the 00:30 reconciliation reach the report within the hour. Each
rebuild is one transaction: the dashboard never sees half a report.
All logic is in `pipeline/summaries.py` and `sql/summaries/` (ADR 0027).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from _shared import DEFAULT_ARGS, pipeline_settings
from airflow.sdk import CronTriggerTimetable, dag, get_current_context, task

from pipeline.db import connect
from pipeline.orchestration import reference_time
from pipeline.summaries import lookback, rebuild_summaries


@dag(
    dag_id="auth_events_daily_summary",
    description="Hourly rebuild of the daily summaries and suspicious activity (3-day lookback)",
    # :07, a few minutes after the :00 incremental run has loaded.
    schedule=CronTriggerTimetable("7 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=DEFAULT_ARGS,
    tags=["auth-events", "summaries"],
    doc_md=__doc__,
)
def auth_events_daily_summary() -> None:
    @task
    def rebuild() -> dict[str, Any]:
        """Delete and re-insert the lookback days in every summary table."""
        context = get_current_context()
        # Manual runs have no logical date in Airflow 3: use the trigger time.
        when = reference_time(context.get("logical_date"), context["dag_run"].run_after)
        first_day, last_day = lookback(when.date())
        settings = pipeline_settings()
        with connect(settings) as conn:
            return rebuild_summaries(conn, first_day, last_day).summary()

    rebuild()


auth_events_daily_summary()
