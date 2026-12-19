# auth-events-pipeline

![ci](https://github.com/dev-aabhinav/auth-events-pipeline/actions/workflows/ci.yml/badge.svg)

A batch data pipeline that turns raw identity-server events (logins, failed
logins, token refreshes, logouts, admin changes) from **Keycloak** into clean,
validated, queryable tables, loaded **idempotently** into **PostgreSQL** and
optionally **BigQuery**, orchestrated by **Apache Airflow**, with daily summary
tables and a **Grafana** dashboard.

All data is **synthetic**: a simulator creates fake users and drives traffic
through Keycloak's real endpoints. No real person's data is used.

> Status: **M0, repository setup and decisions.** The pipeline itself is not
> built yet. See the roadmap below.

## What it will do
- Extract user and admin events from Keycloak's Admin REST API every 15
  minutes, from a stored watermark minus an overlap window, paging through all
  results and keeping every raw response for replay.
- Flatten, normalise to UTC, map user IDs to usernames, tag each event
  (success, failure, token, logout, admin_action) and hash IP addresses.
- Validate every row; failing rows go to a quarantine table with the reason.
- Load idempotently: staging + `INSERT ... ON CONFLICT` into a day-partitioned
  PostgreSQL table, with the watermark advanced in the same transaction;
  staging + `MERGE` into a partitioned, clustered BigQuery table.
- Build daily summaries and a suspicious-activity table, recomputing a 3-day
  lookback so late events are reflected.

## Architecture
```mermaid
flowchart LR
    SIM[Simulator] --> KC[Keycloak]
    KC -->|Admin REST API| D1[Airflow DAG 1<br/>every 15 min]
    D1 --> PG[(PostgreSQL<br/>raw, fact, quarantine,<br/>state, run metrics)]
    D1 -.->|optional| BQ[(BigQuery)]
    PG --> D2[Airflow DAG 2<br/>daily summaries]
    D2 --> PG
    PG --> GF[Grafana]
```
Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Decisions:
[docs/adr/](docs/adr/README.md).

## Quick start
Not runnable yet: `docker compose up` arrives in M1 (Keycloak) and grows each
milestone. Development checks work now:

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check . && mypy && pytest
```

## Measured results
Not measured yet. Every number here will come from a dated run recorded in
[bench/results/](bench/README.md).

## Roadmap
| Milestone | Scope | Status |
|---|---|---|
| M0 | Repo setup, ADRs, CI, first architecture | done |
| M1 | Keycloak + simulator in Docker Compose | not started |
| M2 | Extract: API client, watermark, overlap, raw landing | not started |
| M3 | Transform and validate, quarantine | not started |
| M4 | PostgreSQL load, crash-injection tests | not started |
| M5 | Airflow DAG 1, backfill, DAG import test | not started |
| M6 | BigQuery load (optional) | not started |
| M7 | Daily summaries and dashboard | not started |
| M8 | Measurements | not started |
| M9 | Final docs and demo | not started |

## Repo map
| Path | Contents |
|---|---|
| `pipeline/` | Pipeline logic as a plain Python package (no Airflow imports) |
| `dags/` | Thin Airflow DAG files |
| `simulator/` | Synthetic traffic generator |
| `sql/` | DDL and summary SQL |
| `tests/` | `unit/` (no network) and `integration/` (Docker stack) |
| `bench/` | Measurement scripts and dated raw results |
| `deploy/` | Dockerfiles and service configuration |
| `docs/` | Architecture, ADRs and (later) data model, quality, idempotency, runbook |

## License
MIT, see [LICENSE](LICENSE).
