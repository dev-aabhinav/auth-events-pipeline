"""DAG integrity tests: run inside the Airflow image (CI job `dags`), skipped elsewhere.

    docker build -f deploy/airflow/Dockerfile -t auth-events-pipeline-airflow:local .
    docker run --rm -v "$PWD:/repo:ro" -w /repo -e PYTHONPATH=/repo/dags \\
      auth-events-pipeline-airflow:local \\
      bash -c "pip install -q pytest==9.2.0 &&
               python -m pytest -p no:cacheprovider tests/dags"

They parse dags/ exactly as Airflow's DAG processor does and check the
settings the pipeline's correctness depends on (schedule, intervals, retries,
alerting, one run at a time). The parse happens without any Airflow
Connection or Variable defined, which also proves no DAG file reads secrets
at import time.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow", reason="DAG tests run inside the Airflow image")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

# Internal helper (not public API): turns the SDK's timetable definition into
# the scheduler's timetable, which can compute data intervals. Test-only use.
from airflow.serialization.encoders import coerce_to_core_timetable  # noqa: E402

DAGS_FOLDER = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    # Airflow puts the DAGs folder on sys.path (so `import _shared` works);
    # the docker command above does the same with PYTHONPATH.
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}


def test_expected_dags_and_no_helper_parsed_as_a_dag(dagbag: DagBag) -> None:
    assert sorted(dagbag.dag_ids) == [
        "auth_events_daily_summary",
        "auth_events_incremental",
        "auth_events_maintenance",
    ]
    parsed = sorted(Path(s.file).name for s in dagbag.dagbag_stats)
    assert "_shared.py" not in parsed  # excluded by dags/.airflowignore


def test_incremental_owns_real_15_minute_intervals(dagbag: DagBag) -> None:
    dag = dagbag.dags["auth_events_incremental"]  # .dags: no metadata DB needed
    timetable = coerce_to_core_timetable(dag.timetable)
    assert type(timetable).__name__ == "CronDataIntervalTimetable"
    assert timetable.summary == "*/15 * * * *"
    # A manual trigger at 10:52 owns the last full interval, like the CLI.
    interval = timetable.infer_manual_data_interval(
        run_after=datetime(2026, 12, 23, 10, 52, tzinfo=UTC)
    )
    assert (interval.start, interval.end) == (
        datetime(2026, 12, 23, 10, 30, tzinfo=UTC),
        datetime(2026, 12, 23, 10, 45, tzinfo=UTC),
    )


def test_incremental_run_settings(dagbag: DagBag) -> None:
    dag = dagbag.dags["auth_events_incremental"]  # .dags: no metadata DB needed
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.params["backfill"] is False
    assert dag.get_task("extract").downstream_task_ids == {"load"}
    assert dag.get_task("load").downstream_task_ids == {"sync_bigquery"}
    assert dag.get_task("sync_bigquery").downstream_task_ids == set()


def test_maintenance_runs_daily_with_three_independent_tasks(dagbag: DagBag) -> None:
    dag = dagbag.dags["auth_events_maintenance"]  # .dags: no metadata DB needed
    timetable = coerce_to_core_timetable(dag.timetable)
    assert type(timetable).__name__ == "CronTriggerTimetable"
    assert timetable.summary == "30 0 * * *"
    assert dag.max_active_runs == 1
    assert {t.task_id: t.upstream_task_ids for t in dag.tasks} == {
        "reconcile_previous_day": set(),
        "health_check": set(),
        "retention": set(),
    }
    assert dag.get_task("health_check").retries == 1


def test_summary_rebuilds_hourly_one_run_at_a_time(dagbag: DagBag) -> None:
    dag = dagbag.dags["auth_events_daily_summary"]
    timetable = coerce_to_core_timetable(dag.timetable)
    assert type(timetable).__name__ == "CronTriggerTimetable"
    assert timetable.summary == "7 * * * *"
    assert (dag.catchup, dag.max_active_runs) == (False, 1)
    assert [t.task_id for t in dag.tasks] == ["rebuild"]


def _all_tasks(dagbag: DagBag) -> list[Any]:
    return [task for dag in dagbag.dags.values() for task in dag.tasks]


def test_every_task_retries_with_backoff_and_a_timeout(dagbag: DagBag) -> None:
    for task in _all_tasks(dagbag):
        assert task.retries >= 1, task.task_id
        assert task.retry_exponential_backoff, task.task_id
        assert task.execution_timeout == timedelta(minutes=10), task.task_id


def test_every_task_alerts_on_final_failure(dagbag: DagBag) -> None:
    for task in _all_tasks(dagbag):
        callbacks = task.on_failure_callback
        names = [c.__name__ for c in (callbacks if isinstance(callbacks, list) else [callbacks])]
        assert names == ["alert_on_failure"], task.task_id


def test_sync_bigquery_is_skipped_when_bigquery_is_not_configured(
    dagbag: DagBag, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow.sdk.exceptions import AirflowSkipException

    from pipeline.config import load_settings

    settings = load_settings(
        {"PIPELINE_CLIENT_SECRET": "s", "WAREHOUSE_PASSWORD": "p", "IP_HASH_KEY": "k"}
    )
    task = dagbag.dags["auth_events_incremental"].get_task("sync_bigquery")
    body = task.python_callable  # type: ignore[attr-defined]
    # The DAG file's own namespace: make its pipeline_settings() return
    # settings without BigQuery, instead of reading Airflow connections.
    monkeypatch.setitem(body.__globals__, "pipeline_settings", lambda: settings)
    with pytest.raises(AirflowSkipException, match="not configured"):
        body({})
