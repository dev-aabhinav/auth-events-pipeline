# 0003: Apache Airflow 3.4 with LocalExecutor and the TaskFlow API

- Status: Accepted
- Date: 2026-12-19

## Context
Two scheduled workflows are needed: a 15-minute incremental load and a daily
summary. They need retries with backoff, failure callbacks, a clear notion of
"which time window does this run cover", backfills over past ranges, and a UI to
show in a demo.

The brief suggested Airflow 2.x. Checking Airflow's own support table (README of
apache/airflow, read 2026-12-19): **Airflow 2 reached end of life on
2026-04-22** (2.11.2 is the last release). The current release is **3.4.1**.

## Decision
Use **Apache Airflow 3.4.1** in Docker with the **LocalExecutor** (tasks run as
local processes, no Celery/Redis), a PostgreSQL 18 metadata database (supported
by 3.4.1), and the **TaskFlow API** (`@dag`/`@task` from `airflow.sdk`).
Runs are driven by **data intervals**: each run extracts exactly its own
`[data_interval_start, data_interval_end)` window minus the overlap.

## Alternatives considered
- **Airflow 2.11.** Still the version most tutorials and many job listings
  show. Rejected: end of life, no security fixes. The concepts that matter
  (DAG, task, XCom, data interval, catchup, backfill) are the same in 3.x;
  differences I need to know for interviews are noted in the walkthroughs
  (e.g. `execution_date` is gone, `logical_date` remains; tasks no longer
  talk to the metadata DB directly; backfills are run by the scheduler).
- **Prefect.** Pleasant Python API. Rejected: less common in data-engineering
  job descriptions, and data intervals/backfills are less central to its model.
- **Dagster.** Strong asset and partition model. Rejected: excellent, but its
  concepts (assets, partitions) would take time from the core goals, and
  Airflow is the industry default interviewers expect.
- **cron + scripts.** Rejected: no retries, no run history, no backfill, no UI.
  I would have to build a worse Airflow.

## Consequences
- Heavier stack (api-server, scheduler, DAG processor, metadata DB).
- LocalExecutor is single-machine; scaling is discussed in SYSTEM_DESIGN.md.
- Airflow is installed only in its image, with the official constraints file.

## How I would explain this in an interview
"Airflow is the standard orchestrator, and its data-interval model is exactly
what an incremental pipeline needs: every run knows which time window it owns,
which makes re-runs and backfills deterministic. I chose 3.x because 2.x went
end of life in April 2026; the core concepts carry over."
