# 0001: Repository layout, logic in `pipeline/`, thin DAGs

- Status: Accepted
- Date: 2026-12-19

## Context
The project mixes several kinds of code: Airflow DAGs, pipeline logic
(extract, transform, validate, load), a traffic simulator, SQL, Docker
configuration, measurements and docs. Airflow DAG files are parsed by the
scheduler again and again, and code inside them is hard to unit-test because
it needs an Airflow installation and context.

## Decision
```
dags/        Airflow DAG definitions only (thin: wire tasks, pass settings)
pipeline/    Python package with all pipeline logic, no Airflow imports
simulator/   synthetic Keycloak traffic generator
sql/         DDL and summary SQL (sql/bigquery/ for BigQuery)
tests/       unit/ (no network, no Docker) and integration/ (Docker stack)
bench/       measurement scripts; bench/results/ raw dated outputs
deploy/      Dockerfiles, realm import, Grafana provisioning
docs/        architecture, data model, quality, idempotency, ADRs, runbook
```
`pipeline/` must never import `airflow`. A DAG task is a few lines: build
`Settings`, call one `pipeline` function, return a small summary.

## Alternatives considered
- **Logic inside DAG files.** Common in tutorials. Rejected: every unit test
  would need Airflow installed, and the scheduler would import heavy libraries
  on every parse loop.
- **Separate repos for simulator and pipeline.** Rejected: one person, one demo;
  a single `docker compose up` is simpler from one repo.
- **`src/` layout.** Rejected for readability: `pipeline/` at the top level is
  easier to point at in an interview. Tests install the package with
  `pip install -e .`, so the usual `src/` benefit is small here.

## Consequences
- Unit tests and CI run in seconds without Airflow.
- The same functions can be called from a CLI for replays and benchmarks.
- Airflow-specific behaviour (retries, data intervals) is tested separately
  with a DAG import test and integration runs.

## How I would explain this in an interview
"My DAGs are just wiring. All the real logic is a normal Python package with no
Airflow dependency, so I can unit-test it in milliseconds, reuse it from a CLI
for backfills and benchmarks, and swap the orchestrator without rewriting the
pipeline."
