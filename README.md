# auth-events-pipeline

![ci](https://github.com/dev-aabhinav/auth-events-pipeline/actions/workflows/ci.yml/badge.svg)

A batch data pipeline that turns raw identity-server events (logins, failed
logins, token refreshes, logouts, admin changes) from **Keycloak** into clean,
validated, queryable tables, loaded **idempotently** into **PostgreSQL** and
optionally **BigQuery**, orchestrated by **Apache Airflow**, with daily summary
tables and a **Grafana** dashboard.

All data is **synthetic**: a simulator creates fake users and drives traffic
through Keycloak's real endpoints. No real person's data is used.

> Status: **M3, transform and validation work.** Events are read incrementally
> from Keycloak, landed raw in PostgreSQL, transformed into flat rows with
> hashed IPs, and validated (failing events go to a quarantine table with
> their reasons). Loading into the fact table and Airflow are not built yet.
> See the roadmap below.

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
Requires Docker with Compose. What runs today: Keycloak, its database, the
traffic simulator and the warehouse database; the extract and transform steps
run from the command line. The rest is added milestone by milestone.

```bash
cp .env.example .env        # then replace every CHANGE_ME with a random value
docker compose up -d --build
docker compose logs -f simulator
```
Keycloak's admin console is at http://localhost:8080 (user `admin`, password
from `.env`); the `demo` realm's **Events** tab shows the generated traffic.

Run a scenario on demand:
```bash
docker compose run --rm simulator run --mode brute-force --minutes 1
```
Other modes: `normal`, `spike`, `quiet`, `admin`.

Extract the last full 15-minute interval into the raw landing table (from the
host; Airflow will run this from M5):
```bash
set -a; . ./.env; set +a
export KEYCLOAK_URL=http://localhost:8080 WAREHOUSE_HOST=localhost WAREHOUSE_PORT=5433
python -m pipeline migrate
python -m pipeline extract --run-id try-1
python -m pipeline transform --run-id try-1 --sample 2   # validate, quarantine, show 2 clean rows
```

Development checks:
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check . && mypy && pytest
pytest -m integration        # needs the stack running
```

## Measured results
Not measured yet. Every number here will come from a dated run recorded in
[bench/results/](bench/README.md).

## Roadmap
| Milestone | Scope | Status |
|---|---|---|
| M0 | Repo setup, ADRs, CI, first architecture | done |
| M1 | Keycloak + simulator in Docker Compose | done |
| M2 | Extract: API client, watermark, overlap, raw landing | done |
| M3 | Transform and validate, quarantine | done |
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
| `simulator/` | Synthetic traffic generator (standard library only) |
| `sql/` | Numbered PostgreSQL migrations (and, later, summary SQL) |
| `scripts/` | Developer tools (recording API fixtures) |
| `tests/` | `unit/` (no network, recorded Keycloak fixtures) and `integration/` (Docker stack) |
| `bench/` | Measurement scripts and dated raw results |
| `deploy/` | Keycloak realm import, Dockerfiles, service configuration |
| `docker-compose.yml` | The whole local stack |
| `docs/` | Architecture, data model, data quality, ADRs; later idempotency, runbook |

## License
MIT, see [LICENSE](LICENSE).
