"""Helpers shared by the DAG files: settings from Airflow, retries, alerting.

This is the only place that knows about Airflow Connections and Variables.
It is listed in .airflowignore, so Airflow imports it (from the DAG files) but
does not try to parse it as a DAG file itself.

Secrets reach the tasks as (ADR 0014):
- Connection `keycloak_pipeline`: Keycloak URL, client id and client secret;
- Connection `warehouse`: the warehouse PostgreSQL;
- Variable `ip_hash_key`: the HMAC key for hashing IPs;
- Variable `alert_webhook_url` (optional): where failure alerts are posted.
In Docker Compose these are AIRFLOW_CONN_* / AIRFLOW_VAR_* environment
variables built from .env, so they are never stored in git or in the Airflow
metadata database. Everything else (overlap, page size, ...) is a plain
environment variable, read by pipeline.config like the CLI does.
"""

from __future__ import annotations

import os
from datetime import timedelta
from typing import Any

from airflow.sdk import Connection, Variable

from pipeline.alerts import Failure, format_alert, send_alert
from pipeline.config import Settings, load_settings
from pipeline.orchestration import settings_env


def pipeline_settings() -> Settings:
    """Build Settings inside a running task (never at DAG-parse time).

    Reading Connections/Variables at the top level of a DAG file would run on
    every parse (every 30 seconds or so) and fail the parse if a secret is
    missing; inside a task it runs once per task try.
    """
    env = settings_env(
        os.environ,
        Connection.get("keycloak_pipeline"),
        Connection.get("warehouse"),
        Variable.get("ip_hash_key"),
    )
    return load_settings(env)


def alert_on_failure(context: Any) -> None:
    """on_failure_callback: Airflow calls it once a task has failed with no retries left."""
    ti = context["ti"]
    failure = Failure(
        dag_id=str(ti.dag_id),
        task_id=str(ti.task_id),
        run_id=str(context["run_id"]),
        try_number=int(getattr(ti, "try_number", 0) or 0),
        error=f"{type(context.get('exception')).__name__}: {context.get('exception')}",
        log_url=str(getattr(ti, "log_url", "") or ""),
    )
    send_alert(format_alert(failure), Variable.get("alert_webhook_url", default=""))


# Applied to every task of both DAGs (each DAG can override per task).
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-eng",
    # 3 retries waiting about 1, 2 and 4 minutes: enough to ride out a Keycloak
    # or database restart, short enough that the next 15-minute run is not
    # blocked for long (max_active_runs=1 makes later runs wait).
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    # A hung HTTP call or lock wait must not hold the run forever.
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alert_on_failure,
}
