# auth-events-pipeline

![ci](https://github.com/dev-aabhinav/auth-events-pipeline/actions/workflows/ci.yml/badge.svg)

A batch data pipeline that turns raw identity-server events (logins, failed
logins, token refreshes, logouts, admin changes) from **Keycloak** into clean,
validated, queryable tables, loaded **idempotently** into **PostgreSQL** and
optionally **BigQuery**, orchestrated by **Apache Airflow**, with daily summary
tables and a **Grafana** dashboard.

All data is **synthetic**: a simulator creates fake users and drives traffic
through Keycloak's real endpoints. No real person's data is used.

> Status: **M8, measured.** Events are read incrementally from
> Keycloak, landed raw, transformed (hashed IPs), validated (failures
> quarantined with reasons) and upserted into a day-partitioned PostgreSQL
> table, with the watermark moved in the same transaction. Airflow 3.4
> schedules it with retries, failure alerts and backfills, and a daily DAG
> reconciles yesterday, checks health and applies 30-day retention. When a
> Google Cloud project is configured, every changed day is copied to a
> partitioned, clustered BigQuery table (free sandbox, no billing). It is
> tested against a fake BigQuery client; a run against real BigQuery is not
> measured yet. Every hour a second DAG rebuilds the last 3 days of summary
> tables and flags brute-force and password-spray attacks, and a provisioned
> Grafana dashboard shows them, reading through a SELECT-only database role.
> M8 measured it over a 4-hour session, with crash, re-run, late-data and
> backfill tests checked event by event against Keycloak: see
> [Measured results](#measured-results). Final docs and the demo are next.

## What it will do
- Extract user and admin events from Keycloak's Admin REST API every 15
  minutes, from a stored watermark minus an overlap window, paging through all
  results and keeping every raw response for replay.
- Flatten, normalise to UTC, map user IDs to usernames, tag each event
  (success, failure, token, logout, admin_action) and hash IP addresses.
- Validate every row; failing rows go to a quarantine table with the reason.
- Load idempotently: staging + `INSERT ... ON CONFLICT` into a day-partitioned
  PostgreSQL table, with the watermark advanced in the same transaction;
  optionally a copy in a partitioned, clustered BigQuery table, where each
  changed day's partition is replaced by a load job (the free sandbox allows
  no `MERGE`; ADR 0026).
- Build daily summaries and a suspicious-activity table (brute force on one
  account, password spray from one IP, with sliding windows), rebuilding a
  3-day lookback every hour so late events are reflected (ADR 0027).
- Show it all on a Grafana dashboard provisioned from files, through a
  read-only database role that can't see raw IPs.

## Architecture
```mermaid
flowchart LR
    SIM[Simulator] --> KC[Keycloak]
    KC -->|Admin REST API| D1[Airflow DAG 1<br/>every 15 min]
    D1 --> PG[(PostgreSQL<br/>raw, fact, quarantine,<br/>state, run metrics)]
    D1 -.->|optional: changed days| BQ[(BigQuery copy)]
    PG --> D2[Airflow DAG 2<br/>hourly: rebuild 3 days of<br/>summaries + suspicious activity]
    D2 --> PG
    PG -->|read-only role| GF[Grafana]
```
Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Decisions:
[docs/adr/](docs/adr/README.md).

## Quick start
Requires Docker with Compose. What runs: Keycloak, its database, the traffic
simulator, the warehouse database, Airflow (metadata database, api-server,
scheduler, DAG processor) running the pipeline every 15 minutes and the
summaries every hour, and Grafana.

```bash
cp .env.example .env        # then replace every CHANGE_ME with a random value
docker compose up -d --build
docker compose ps           # all healthy; airflow-init and pipeline-migrate exit 0
```
- Airflow UI: http://localhost:8081 (user and password from `.env`,
  `AIRFLOW_ADMIN_*`). `auth_events_incremental` starts on its own; the first
  run is the last full 15-minute interval.
- Grafana: http://localhost:3000 (user and password from `.env`,
  `GRAFANA_ADMIN_*`). The *Auth events* dashboard is the home page.
- Keycloak admin console: http://localhost:8080 (user `admin`, password from
  `.env`); the `demo` realm's **Events** tab shows the generated traffic.
- Operating it (health queries, alerts, backfills, failures):
  [docs/RUNBOOK.md](docs/RUNBOOK.md).

Backfill a past range through Airflow (4 runs, 09:00–10:00):
```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id auth_events_incremental \
  --from-date 2026-12-21T09:00:00+00:00 --to-date 2026-12-21T09:45:00+00:00
```

Run a scenario on demand:
```bash
docker compose run --rm simulator run --mode brute-force --minutes 1
```
Other modes: `normal`, `spike`, `quiet`, `spray` (one IP, one wrong password on many accounts), `admin`.
After the next 15-minute load and the hourly summary run (at :07, or trigger
`auth_events_daily_summary` in Airflow), the attack appears in the dashboard's
*Suspicious activity* table.

Any pipeline command inside the stack, with the settings from `.env`:
```bash
docker compose run --rm pipeline summaries --day 2026-12-23 --days 5   # rebuild 5 days
```

The same pipeline from the command line, without Airflow (from the host):
```bash
set -a; . ./.env; set +a
export KEYCLOAK_URL=http://localhost:8080 WAREHOUSE_HOST=localhost WAREHOUSE_PORT=5433
python -m pipeline migrate
python -m pipeline run --run-id try-1        # extract → transform → validate → load
python -m pipeline load --run-id try-1       # load the same run again: 0 inserted, all unchanged
```
Step by step instead: `extract --run-id ID`, `transform --run-id ID --sample 2`,
`load --run-id ID`. Each run is recorded in the `pipeline_runs` table.

Development checks:
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check . && mypy && pytest
pytest -m integration        # needs the stack running
```
DAG integrity tests run inside the Airflow image (as CI does); the command is at
the top of `tests/dags/test_dag_integrity.py`.

Optional BigQuery copy (free sandbox, no billing account): create a project and
a service-account key, save it as `secrets/gcp-key.json` (git-ignored), set
`BIGQUERY_PROJECT` in `.env` and `docker compose up -d`. Steps and checks:
[RUNBOOK, BigQuery](docs/RUNBOOK.md#bigquery-optional). Without it, the task
`sync_bigquery` shows as skipped.
```bash
python -m pipeline bigquery-sync                     # copy changed days
python -m pipeline bigquery-check --start-date 2026-12-19 --end-date 2026-12-23
```

## Measured results
Measured on 2026-12-23 on one machine (4 vCPU, 15.7 GiB RAM, everything in
Docker Compose), with **synthetic data only**. The commands, raw output and
machine details are in
[bench/results/2026-12-23-m8-measurements/](bench/results/2026-12-23-m8-measurements/README.txt).
Correctness is checked event by event against Keycloak's own event tables
([bench/m8/reconcile.py](bench/m8/reconcile.py)).

| What | Result |
|---|---|
| Long session | 4 hours: normal traffic, plus each hour a 10x spike and a brute-force attack; one password spray. 16 scheduled runs, 16 succeeded on the first try. 31,691 events loaded. |
| Rows inserted per 15-minute run | normal: p50 760, max 836 (n = 8); spike: p50 5,563, max 5,740 (n = 4) |
| Seconds per run (pipeline work) | normal: p50 1.37, max 1.49; spike: p50 2.60, max 3.26; all 16: p50 1.49 |
| Seconds per step, all 16 runs (p50 / max) | extract 0.17 / 0.79, transform 0.19 / 0.44, load 0.10 / 0.27 |
| Event to warehouse (load latency) | p50 5.9 min, p95 13.3 min (n = 31,691); set mostly by the 15-minute schedule |
| Quarantine | 50 known-bad events injected into Keycloak (10 cases, 5 each): 50 quarantined with exactly the expected rules, 0 loaded. Organic traffic: 0 quarantined. Share over the session: 50 of 31,741 (0.158%), all injected |
| Same window run twice | 6,184 events: 0 inserted, 6,184 unchanged, both times; 0 duplicate keys |
| Crash between load and watermark update (and at 3 other checkpoints) | process killed with `os._exit(9)` on 6,586 real events: nothing kept every time; the next load completed; 0 duplicates, 0 missing (3 repetitions) |
| Late events (written into Keycloak after the watermark passed them) | 2 min behind the watermark: picked up by the next run's overlap. 23 min to 3½ days behind: missed, found by the reconcile, and loaded by a backfill (exactly 5 each). The summaries changed at the next hourly rebuild inside the 3-day lookback; an older day needed the manual rebuild |
| Backfill | 11,805 events over 5 days into an empty database: 2.31–2.56 s (3 runs); 0 duplicates, 0 missing; a second backfill inserted 0 |
| After the session | Keycloak 44,172 events = 44,122 loaded + 50 quarantined; 0 duplicates, 0 missing, 0 extra |
| Dashboard queries (as the read-only role, 3-day range) | slowest panel p95 13.8 ms; fact-table panels read 2 of 5 day partitions |
| Detection | every brute-force run against an enabled account (4) and the spray were flagged. Spike mode also produced 24 false brute-force findings (see below) |
| BigQuery | not measured yet (not connected) |

**Known issue found by M8.** The simulator's spike replays normal traffic at
10x the rate over the same 60 synthetic residents: each one makes about 33
visits in 10 minutes. Ordinary typos then reach the brute-force threshold (10
failures in 10 minutes), which produced 24 false findings, all during spikes.
None peaked outside a spike. Not changed yet; see
[detections_analysis.txt](bench/results/2026-12-23-m8-measurements/detections_analysis.txt).

## Roadmap
| Milestone | Scope | Status |
|---|---|---|
| M0 | Repo setup, ADRs, CI, first architecture | done |
| M1 | Keycloak + simulator in Docker Compose | done |
| M2 | Extract: API client, watermark, overlap, raw landing | done |
| M3 | Transform and validate, quarantine | done |
| M4 | PostgreSQL load, crash-injection tests | done |
| M5 | Airflow DAG 1, backfill, retries and alerts, maintenance DAG, DAG import test | done |
| M6 | BigQuery copy (optional, sandbox), change detection per day | done (real BigQuery run not measured yet) |
| M7 | Summaries, suspicious activity, DAG 2, Grafana dashboard | done |
| M8 | Measurements | done (BigQuery not measured yet) |
| M9 | Final docs and demo | not started |

## Repo map
| Path | Contents |
|---|---|
| `pipeline/` | Pipeline logic as a plain Python package (no Airflow imports) |
| `dags/` | Thin Airflow DAG files (incremental, daily summary, maintenance) and their shared helpers |
| `simulator/` | Synthetic traffic generator (standard library only) |
| `sql/` | Numbered PostgreSQL migrations; `sql/summaries/` summary SQL; `sql/bigquery/` BigQuery queries |
| `scripts/` | Developer tools (recording API fixtures) |
| `tests/` | `unit/` (no network, recorded Keycloak fixtures), `integration/` (Docker stack), `dags/` (inside the Airflow image) |
| `bench/` | Measurement scripts and dated raw results |
| `deploy/` | Keycloak realm import, Dockerfiles, Grafana provisioning and dashboard (`deploy/grafana/`) |
| `docker-compose.yml` | The whole local stack |
| `docs/` | Architecture, data model, data quality, idempotency and late data, runbook, ADRs |
| `secrets/` | Not in git: your local service-account key (`gcp-key.json`) |

## License
MIT, see [LICENSE](LICENSE).
