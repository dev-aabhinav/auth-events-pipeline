# 0024: Airflow deployment and DAG design

- Status: Accepted
- Date: 2026-12-23
- Builds on: 0001 (thin DAGs), 0003 (Airflow 3.4, LocalExecutor), 0014 (secrets)

## Context
M5 schedules the pipeline that M2–M4 built as a command-line tool. Decisions
needed: how the pipeline code gets into Airflow, how tasks get secrets, how a
run knows its time interval, how work is split into tasks, and what happens on
failure. Facts checked on 2026-12-23 against the 3.4.1 image and docs:

- The official `apache/airflow:3.4.1-python3.12` image already contains the
  libraries the pipeline needs, at the versions in Airflow's constraints file:
  pandas 3.1.2, psycopg 3.3.9 (binary), requests 2.34.2.
- In Airflow 3, `schedule="*/15 * * * *"` means `CronTriggerTimetable`
  (`[scheduler] create_cron_data_intervals = False`): each run's
  `data_interval_start == data_interval_end`. An incremental extract needs a
  real interval.
- Task code receives pendulum `DateTime` objects; subtracting two of them gives
  a pendulum `Interval`, and `Interval // timedelta` raises. This broke the
  first real run (`'datetime.timedelta' object has no attribute
  '_to_microseconds'`).
- Airflow 3 tasks talk to the api-server (Task Execution API) instead of the
  metadata database, so the api-server must be up for tasks to run.
- A run triggered by hand in Airflow 3 has **no logical date and no data
  interval**: the first manual runs failed with `KeyError:
  'data_interval_start'` and `KeyError: 'logical_date'`.

## Decision
**Image.** `deploy/airflow/Dockerfile` extends the official 3.4.1 image and
installs the pipeline with `pip install --no-deps --no-build-isolation -e .`,
followed by `pip check`. `--no-deps` stops pip from changing any library
Airflow pinned. `pip check` fails the build if the pipeline's ranges in
pyproject.toml are not met. `--no-build-isolation` uses the image's setuptools,
so the build needs no network. DAG files are mounted read-only from `./dags`.

**Services.** These run alongside the existing stack:
- a separate `airflow-db` (PostgreSQL 18) for metadata;
- `airflow-init`, which migrates the metadata schema and creates the FAB admin
  user (password from `.env`);
- `airflow-apiserver` on host port 8081, because Keycloak has 8080;
- `airflow-scheduler`, which runs the tasks itself with the LocalExecutor;
- `airflow-dag-processor`;
- a one-shot `pipeline-migrate` that applies `sql/*.sql` before the scheduler
  starts.

There is no triggerer, because no task is deferrable. DAGs start unpaused, so
`docker compose up` starts the schedule.

**Secrets.** Tasks read Connection `keycloak_pipeline`, Connection `warehouse`,
Variable `ip_hash_key` and the optional Variable `alert_webhook_url`. Compose
defines them as `AIRFLOW_CONN_*` / `AIRFLOW_VAR_*` environment variables built
from `.env`, so they are never in git and never stored in the metadata
database. `pipeline.orchestration.settings_env` maps them to `Settings`.
Connections are read inside tasks, never at parse time.

**Intervals.** The incremental DAG uses
`CronDataIntervalTimetable("*/15 * * * *", timezone="UTC")`. The run for
`[10:30, 10:45)` starts at 10:45. `run_interval()` converts Airflow's
datetimes to plain UTC `datetime`s and refuses an empty interval. So if
someone changes the schedule back to a cron string, runs fail loudly; they
don't extract nothing and still move the watermark. A manual run (no data
interval) owns the last full 15-minute interval before its `run_after`, the
same rule the CLI uses. The maintenance DAG uses `run_after` when there is no
logical date (`reference_time()`).

**Tasks.** `extract` → `load`, both thin wrappers around
`pipeline.orchestration.extract_step` / `load_step`.
- `extract` records the run (`start_run`, which counts attempts) and lands raw
  pages.
- `load` reads only raw pages. So a retry of `load` reloads the same data
  without calling the events API again; it uses `resume_run`, so the attempt
  count stays the same.
- XCom carries only a small summary (counts, seconds).
- `catchup=False`, `max_active_runs=1`.

**Backfill.** `airflow backfill create` creates runs with run type `backfill`.
Those runs (and manual runs with param `backfill=true`) ignore the watermark
and read exactly their own interval.

**Failure.** Every task has:
- 3 retries with exponential backoff (1, 2, 4 minutes, at most 10);
- a 10-minute execution timeout;
- an `on_failure_callback`. It fires only after the last retry, logs an
  `ALERT` line, and posts `{"text": ...}` to the webhook when one is set. The
  callback never raises, and never logs the webhook URL.

The failed run is also recorded in `pipeline_runs` with its error.

**Maintenance DAG.** `auth_events_maintenance` runs daily at 00:30 UTC on a
`CronTriggerTimetable`: it needs a point in time, not an interval. It has three
independent tasks:
- reconcile the previous UTC day as a backfill run;
- health check: both watermarks less than 1 hour behind, and the default
  partition empty;
- 30-day retention for `raw_events` and `quarantine_events`.

**Tests.** `tests/dags/` runs inside the built image in a CI job. It checks:
- no import errors;
- the timetable type and a computed interval;
- retries, timeouts and callbacks on every task;
- that `_shared.py` is not parsed as a DAG.

## Alternatives considered
- **Install the pipeline with its dependencies** (`pip install .`). Rejected:
  pip may upgrade pandas or psycopg past Airflow's constraints and break
  Airflow in ways only seen at runtime.
- **`_PIP_ADDITIONAL_REQUIREMENTS` at container start.** Rejected: the
  official docs call it a quick-check option only; it installs on every start
  and needs the network.
- **One task calling `run_pipeline`.** Simpler. Rejected: a database blip
  during the load would re-extract from Keycloak on retry, and the UI could not
  show which step failed or how long each took.
- **Separate tasks for user lookup, transform, validate and load.** Rejected:
  the transform output would have to be passed between tasks. That means
  either a large XCom or another staging table, and nothing needs to retry
  transform without load.
- **`catchup=True`.** Rejected: after a pause it creates one run per missed 15
  minutes. The watermark already makes the next run read the whole gap
  (ADR 0018), and past ranges are loaded deliberately with
  `airflow backfill create`.
- **Secrets in the metadata DB (UI-created Connections).** Workable, but not
  reproducible from `.env` and easy to forget. Environment variables keep one
  source of truth. A secrets backend (Vault, GCP Secret Manager) is the
  production answer, and is a configuration change.
- **SimpleAuthManager (Airflow 3's default).** It generates a password file at
  start. Rejected for the demo: FAB gives a fixed login from `.env`.

## Consequences
- Changing `pipeline/` needs an image rebuild (`docker compose up -d --build`);
  changing a DAG file does not.
- The stack now runs 10 containers (8 long-running, 2 one-shot). Memory use:
  not measured yet (M8).
- The DAG tests depend on one internal helper
  (`airflow.serialization.encoders.coerce_to_core_timetable`) to compute an
  interval. If an Airflow upgrade moves it, only the test changes.
- `pipeline_runs.attempt` counts extract attempts (the task's own retries
  included); Airflow's UI shows the per-task try numbers.

## How I would explain this in an interview
"The DAGs are thin: Airflow decides *when* and *which interval*, and plain
Python functions do the work, so I can unit-test them without Airflow. The
pipeline is baked into the official image with `--no-deps`, so Airflow's pinned
libraries are never touched. Each run owns a real 15-minute data interval,
which in Airflow 3 means choosing `CronDataIntervalTimetable` explicitly. A
guard fails the run if the interval is empty. Extract and load are separate
tasks, so a load retry replays raw data instead of calling the API again.
Retries back off exponentially, and only the final failure alerts."
