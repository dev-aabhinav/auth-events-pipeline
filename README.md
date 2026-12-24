# auth-events-pipeline

![ci](https://github.com/dev-aabhinav/auth-events-pipeline/actions/workflows/ci.yml/badge.svg)

A batch data pipeline that turns raw identity-server events (logins, failed
logins, token refreshes, logouts, admin changes) from **Keycloak** into clean,
validated, queryable tables, loaded **idempotently** into **PostgreSQL** and
optionally **BigQuery**, orchestrated by **Apache Airflow**, with daily summary
tables and a **Grafana** dashboard.

All data is **synthetic**: a simulator creates fake users and drives traffic
through Keycloak's real endpoints. No real person's data is used.

> Status: **complete (M9).** Events are read incrementally from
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
> [Measured results](#measured-results). M9 fixed a false-alarm problem
> the measurements found (in the simulator's spike shape, ADR 0028) and
> re-measured. All data is synthetic.

## What it does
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
Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Requirements, failure
modes and how it would scale: [docs/SYSTEM_DESIGN.md](docs/SYSTEM_DESIGN.md).
Decisions: [docs/adr/](docs/adr/README.md).

## Quick start
Requires Docker with Compose. What runs: Keycloak, its database, the traffic
simulator, the warehouse database, Airflow (metadata database, api-server,
scheduler, DAG processor) running the pipeline every 15 minutes and the
summaries every hour, and Grafana.

```bash
python3 deploy/vm/make_env.py   # writes .env from .env.example with new random secrets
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
- Every port is published on 127.0.0.1 only (`PUBLISH_ADDRESS` in `.env`).

**Public demo on a free VM.** `deploy/vm/` turns a fresh Ubuntu 24.04 VM
(Oracle Cloud Always Free, Arm) into the running demo at first boot:
- Grafana is public, read-only and has no login;
- everything else is reachable only through SSH;
- secrets are generated on the VM.

Steps, costs and what was tested: [docs/DEPLOY_VM.md](docs/DEPLOY_VM.md)
(ADR 0029). Not yet run on a real Oracle VM.

Backfill a past range through Airflow (4 runs, 09:00–10:00):
```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id auth_events_incremental \
  --from-date 2026-12-21T09:00:00+00:00 --to-date 2026-12-21T09:45:00+00:00
```

Run a scenario on demand:
```bash
docker compose run --rm simulator run --mode brute-force --minutes 1
```
Other modes: `normal`, `spike` (10x the visits from a crowd of 10x the people, 600 by default, so each person's rate stays normal; ADR 0028), `quiet`, `spray` (one IP, one wrong password on many accounts), `admin`.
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
| Detection (M8, old spike shape) | every brute-force run against an enabled account (4) and the spray were flagged. Spike mode also produced 24 false brute-force findings (see below) |
| BigQuery | not measured yet (not connected) |

**Found by M8, fixed in M9.**
- M8's spikes replayed normal traffic at 10x the rate over the same 60
  synthetic residents: about 33 visits each in 10 minutes. Ordinary typos
  then reached the brute-force threshold, which produced 24 false findings,
  all during spikes.
- M9 changed the simulator, not the rule: a spike is now 10x the *people*
  (a crowd of 600, each at the normal rate; ADR 0028). The same 4-hour
  session was re-run with the same seeds
  ([bench/results/2026-12-23-m9-spike-crowd/](bench/results/2026-12-23-m9-spike-crowd/README.txt)):

| What (M9 session, 2026-12-23 20:00–24:00 UTC) | Result |
|---|---|
| False brute-force findings | **0** (M8: 24) |
| Attacks flagged | 4 of 5, as in M8. The miss is a brute force against an account the simulator had disabled, excluded by design |
| Rows inserted per run | normal: p50 746, max 828; spike: p50 5,644, max 5,892 |
| Seconds per run | normal: p50 1.40, max 1.84; spike: p50 2.69, max 2.86 |
| Load latency | p50 5.8 min, p95 13.1 min (n = 32,023) |
| After the session | Keycloak 78,254 events = 78,254 loaded; 0 duplicates, 0 missing, 0 extra |

![Demo: the Grafana dashboard, then Airflow's incremental DAG and its runs](docs/demo.gif)

*Recorded 2026-12-24 at 00:09 UTC, after both sessions (synthetic data;
`docs/demo.gif`).*
- *The tiles and charts cover the last 24 hours. The gap from 17:03 to 19:46 UTC
  is the time the Docker daemon was stopped.*
- *"Quarantined 50" is the 50 bad events injected in M8.*
- *The suspicious-activity panels cover 3 days, so they still show M8's 24
  false findings from Dec 23, made before the fix. The M9 session added
  none.*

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
| M9 | Spike fix and re-measure, system design, final docs, demo | done |
| M9 (deploy) | One-VM public demo kit (Oracle Always Free) | ready and tested locally; not yet run on Oracle |

## Repo map
| Path | Contents |
|---|---|
| `pipeline/` | Pipeline logic as a plain Python package (no Airflow imports) |
| `dags/` | Thin Airflow DAG files (incremental, daily summary, maintenance) and their shared helpers |
| `simulator/` | Synthetic traffic generator (standard library only) |
| `sql/` | Numbered PostgreSQL migrations; `sql/summaries/` summary SQL; `sql/bigquery/` BigQuery queries |
| `scripts/` | Developer tools (recording API fixtures) |
| `tests/` | `unit/` (no network, recorded Keycloak fixtures), `integration/` (Docker stack), `dags/` (inside the Airflow image) |
| `bench/` | Measurement scripts (`bench/m8/`: reconcile against Keycloak, session driver, run stats, injection, backfill and crash, dashboard timings, detections) and dated raw results |
| `deploy/` | Keycloak realm import, Dockerfiles, Grafana provisioning and dashboard (`deploy/grafana/`), public demo VM kit (`deploy/vm/`) |
| `docker-compose.yml` | The whole local stack |
| `docs/` | System design, architecture, data model, data quality, idempotency and late data, runbook, VM deployment, ADRs |
| `secrets/` | Not in git: your local service-account key (`gcp-key.json`) |

## License
MIT, see [LICENSE](LICENSE).
