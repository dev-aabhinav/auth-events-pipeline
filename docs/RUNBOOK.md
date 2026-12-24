# Runbook

How to operate the pipeline: start it, see what it is doing, and handle each
kind of failure. Commands run from the repo root. `psql` below means:

```bash
docker compose exec warehouse-db psql -U pipeline -d warehouse
```

All data is synthetic (ADR 0016).

## Start, stop, look around
```bash
python3 deploy/vm/make_env.py     # .env with new random secrets (never overwrites an existing .env)
docker compose up -d --build      # whole stack; Airflow DAGs start unpaused
docker compose ps                 # every service "healthy"; *-init / pipeline-migrate "Exited (0)"
docker compose down               # stop (volumes keep all data)
```

| What | Where |
|---|---|
| Airflow UI | http://localhost:8081 (`AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD`) |
| Keycloak admin console | http://localhost:8080 (`admin` / `KC_BOOTSTRAP_ADMIN_PASSWORD`) |
| Warehouse | `localhost:5433`, database `warehouse`, user `pipeline` |

Every port is published on 127.0.0.1 only. On the public demo VM, see
[DEPLOY_VM.md](DEPLOY_VM.md) for the SSH tunnel.

After changing `pipeline/` code, rebuild: `docker compose up -d --build`.
DAG files in `dags/` are re-parsed automatically.

The simulator creates its synthetic people when it starts: 60 regular
residents plus the spike crowd, 600 in total (ADR 0028). Seeding is safe to
repeat. On a stack created before M9, rebuild and seed once. Otherwise the
540 new crowd members don't exist in Keycloak, and their spike logins come
back as `user_not_found` failures:
```bash
docker compose up -d --build simulator && docker compose run --rm simulator seed
```

## Is it healthy?
```sql
-- Watermarks: should be at most ~15-30 minutes behind now.
SELECT stream, watermark, now() - watermark AS lag, updated_by_run FROM pipeline_state;

-- Recent runs, newest first.
SELECT run_id, status, attempt, events_extracted, rows_inserted, rows_unchanged,
       rows_quarantined, error
  FROM pipeline_runs ORDER BY started_at DESC LIMIT 10;

-- Must be 0 (the load always creates the day's partition first).
SELECT count(*) FROM fact_auth_events_default;
```
The `auth_events_maintenance` DAG checks the last two every day at 00:30 UTC
and alerts if a watermark is more than 1 hour behind or the default partition
has rows.

## Alerts
A task that fails after its 3 retries (about 1 + 2 + 4 minutes apart) calls
`alert_on_failure`. The alert is:
- always an `ALERT ...` line in that task's log, at ERROR level;
- also a POST of `{"text": "..."}` to `ALERT_WEBHOOK_URL`, if that is set in
  `.env` (Slack-style incoming webhook).

The message names the DAG, task, run, try number, error, and a link to the
log. The failed run is also in `pipeline_runs` with `status = 'failed'` and
the error.

**Do I need to do anything after a failed incremental run?** Usually no. The
watermark did not move, so the next scheduled run reads from the old watermark
and picks up the failed interval too (ADR 0018). Fix the cause; the gap fills
itself. To re-run the failed run itself: in the UI, open the run and choose
*Clear* (re-running is idempotent).

## Failure playbook
| Symptom (error in alert / pipeline_runs) | Likely cause | Action |
|---|---|---|
| `KeycloakUnavailableError`, `ConnectionError` | Keycloak down or restarting | `docker compose ps keycloak`; `docker compose up -d keycloak`. The next run catches up. |
| `KeycloakApiError: 401/403` | Wrong client secret, or the service account lost `view-events`/`view-users` | Check `PIPELINE_CLIENT_SECRET` matches the realm; recreate the Airflow containers after changing `.env`. |
| `OperationalError` (psycopg) | Warehouse down or wrong password | `docker compose ps warehouse-db`; check `WAREHOUSE_PASSWORD`. |
| `EmptyIntervalError` | Someone changed the incremental DAG's schedule to a plain cron string | Restore `CronDataIntervalTimetable` (ADR 0024). |
| `ExtractError` | Keycloak returned something unexpected (order, range, non-list) | Read the task log; the raw pages of the failed run are kept for inspection. |
| `ConfigError: missing required settings` | A secret is empty in `.env` | Fill it, then `docker compose up -d` to recreate the containers. |
| `HealthCheckError: ... watermark ... behind` | The incremental DAG is paused, failing, or the scheduler is down | Check the DAG is unpaused and its last runs; `docker compose ps airflow-scheduler`. |
| `HealthCheckError: ... rows in fact_auth_events_default` | A bug, or a manual insert, put rows outside a day partition | See "Rows in the default partition" below. |
| Many rows quarantined | Bad events or a rule too strict | `SELECT rule_ids, count(*) FROM quarantine_events GROUP BY 1;` and DATA_QUALITY.md. |

## Backfill a past range
Loads (or re-loads) a range of 15-minute intervals. Backfill runs ignore the
watermark and never move it backwards or across a gap (ADR 0025).
```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id auth_events_incremental \
  --from-date 2026-12-21T09:00:00+00:00 --to-date 2026-12-21T09:45:00+00:00 \
  --max-active-runs 1
```
`--from-date`/`--to-date` are the logical dates (interval starts), both
inclusive: the example creates 4 runs covering 09:00–10:00. Already loaded
rows come back as `rows_unchanged`. Keycloak keeps events for 7 days
(`eventsExpiration` in the realm); older ranges can only be replayed from
`raw_events` (kept 30 days), with `python -m pipeline load --run-id <old run>`.

The same from the command line, for one arbitrary range (or inside the stack:
`docker compose run --rm pipeline run --backfill ...`; any CLI command works
that way, with the settings from `.env`):
```bash
set -a; . ./.env; set +a
export KEYCLOAK_URL=http://localhost:8080 WAREHOUSE_HOST=localhost WAREHOUSE_PORT=5433
python -m pipeline run --backfill --start 2026-12-21T09:45:00Z --end 2026-12-22T00:00:00Z \
  --run-id repair__2026-12-21
```

## A gap in loaded data
If a range is missing from `fact_auth_events` but the watermark is past it
(this happened once, before ADR 0025), backfill the range as above. The load
is idempotent, so overlapping an already loaded range is harmless. Check:
```sql
SELECT date_trunc('hour', event_time) AS hour, count(*)
  FROM fact_auth_events WHERE event_time >= '2026-12-21' GROUP BY 1 ORDER BY 1;
```

## Rows in the default partition
They block creating that day's partition. Move them out in one transaction
(replace the date):
```sql
BEGIN;
CREATE TEMP TABLE moved AS SELECT * FROM fact_auth_events_default WHERE event_date = '2031-01-01';
DELETE FROM fact_auth_events_default WHERE event_date = '2031-01-01';
CREATE TABLE fact_auth_events_p20310101 PARTITION OF fact_auth_events
  FOR VALUES FROM ('2031-01-01') TO ('2031-01-02');
INSERT INTO fact_auth_events SELECT * FROM moved;
COMMIT;
```
Then find out how they got there: the load never inserts there itself.

## Daily maintenance
`auth_events_maintenance` (00:30 UTC) has three independent tasks:
- `reconcile_previous_day`: re-extracts and reloads yesterday (run id
  `reconcile__YYYY-MM-DD`). `rows_inserted > 0` in its `pipeline_runs` row
  means late events were caught; many of them would suggest raising
  `EXTRACT_OVERLAP_MINUTES`.
- `health_check`: see above.
- `retention`: deletes `raw_events` and `quarantine_events` older than 30 days
  (ADR 0020). Deleted counts are in the task's return value (XCom).

Run it now: Airflow UI → `auth_events_maintenance` → *Trigger*, or
`docker compose exec airflow-scheduler airflow dags trigger auth_events_maintenance`.
A manual run reconciles the day before the trigger time.

## Manual runs of the incremental DAG
*Trigger* (or `airflow dags trigger auth_events_incremental`) runs the last
full 15-minute interval before now: Airflow 3 gives manual runs no data
interval, so the task picks it like the CLI does. Its window still starts at
the watermark minus the overlap, so it is harmless at any time. Tick the
`backfill` param to read exactly that interval, ignoring the watermark.

## Summaries and the dashboard (M7)
- **Grafana:** http://localhost:3000, user and password `GRAFANA_ADMIN_*`
  from `.env`. The dashboard *Auth events* is the home page. It is
  provisioned from `deploy/grafana/`, so edits in the UI can't be saved:
  change the JSON in git and `docker compose restart grafana`.
- **Freshness.** The stat tiles are live (last 24 hours). Charts and tables
  come from the summary tables, which `auth_events_daily_summary` rebuilds
  every hour at :07 for the last 3 days. A finding from 10:01 therefore
  appears after the 10:15 load and the 11:07 rebuild at the latest; trigger
  the DAG to see it sooner.
- **Rebuild by hand** (for example after a backfill older than 3 days):
  `docker compose run --rm pipeline summaries --day 2026-12-20 --days 5`
  rebuilds Dec 16–20.
  It is safe at any time: one transaction, one rebuild at a time.
- **A panel shows an error.** Run its SQL in `psql` as the role:
  `SET ROLE dashboard_reader;` and paste the query (with dates in place of
  `$__timeFilter`). `permission denied` means a table was added without a
  `GRANT` (on purpose: new tables are invisible to the dashboard until
  granted in a migration).
- **"password authentication failed for dashboard_reader".**
  `DASHBOARD_DB_PASSWORD` changed in `.env`. Run `docker compose up -d`:
  `pipeline-migrate` sets the new password, and Grafana reads it at start.
- **A suspicious finding.** `brute_force_user` names an account; with
  *Then logged in = YES*, treat the account as compromised (reset its
  password in Keycloak, check its sessions). `password_spray_ip` names a
  hashed IP; find the attempts with
  `SELECT event_time, username, error FROM fact_auth_events WHERE ip_hash = '<hash>' AND event_date = '<day>';`.
  All data here is synthetic; the steps are what you would do for real.

## Check the warehouse against Keycloak (M8)
`bench/m8/reconcile.py` compares the warehouse with Keycloak's own event
tables, event by event, per stream and day:
- every Keycloak event must be loaded exactly once or quarantined;
- it exits 1 on any duplicate, missing or extra event.

```bash
PYTHONPATH=. .venv/bin/python -m bench.m8.reconcile
```
- By default it checks everything up to the lowest watermark;
  `--since`/`--until` narrow it.
- "missing" on an old day means late events behind the watermark: backfill
  that window (see "Backfill a past range"). If that day is older than the
  3-day summaries lookback, rebuild it too:
  `docker compose run --rm pipeline summaries --day <day> --days 1`.
- Keycloak deletes events after 7 days, so only that range can be checked.

## BigQuery (optional)
BigQuery holds a copy of `fact_auth_events`, one partition per day (ADR 0026).
Without `BIGQUERY_PROJECT`, the task `sync_bigquery` shows as *skipped*, which
is normal.

### Connect the free sandbox (no billing account, nothing can be charged)
1. Open the Google Cloud console's BigQuery page, sign in and create a
   project. Without a billing account it runs in sandbox mode (a banner says
   so). Note the **project ID** (lower case, e.g. `auth-events-demo-123`).
2. IAM & Admin → Service accounts → *Create*, e.g. `auth-events-pipeline`.
   Grant it, on the project, **BigQuery Data Editor** (create the dataset and
   table, write data) and **BigQuery Job User** (run load and query jobs).
3. The service account → Keys → *Add key* → JSON. Save the file as
   `secrets/gcp-key.json` in the repo folder. `secrets/` is git-ignored;
   check with `git status`, which must not list it. If key creation is
   blocked, an organisation policy forbids keys; a personal account without
   an organisation normally allows them.
4. On Linux, the Airflow containers run as user 50000, so they must be able
   to read the file: `chmod 755 secrets && chmod 644 secrets/gcp-key.json`.
   That also makes it readable to other users of your machine; on a shared
   machine, use a secrets backend instead.
5. In `.env`: `BIGQUERY_PROJECT=<project id>` (keep
   `GOOGLE_APPLICATION_CREDENTIALS=./secrets/gcp-key.json`, which the CLI uses;
   Compose mounts the same file into Airflow). Then `docker compose up -d`.
6. The next 15-minute run creates the dataset and table and copies every day
   with rows in the last `BIGQUERY_SYNC_LOOKBACK_DAYS` (30). Or start it now:
   `docker compose run --rm pipeline bigquery-sync`.
   If it fails with a 403 on the dataset, create the dataset `auth_events`
   yourself in the console (location US) and run it again.
7. Check: `docker compose run --rm pipeline bigquery-check
   --start-date <first day> --end-date <today>`. It prints one
   line per day with both counts and exits 1 if any day differs.
8. Save the output of steps 6 and 7 (with date, machine and data volume) in a
   new `bench/results/<date>-m6-bigquery-real/` folder. Until then, the docs
   say real BigQuery numbers are not measured yet.

Cost: in the sandbox nothing is billable. If billing is enabled later, load
jobs are still free, and `bigquery-check` refuses any query that would bill
more than `BIGQUERY_MAX_BYTES_BILLED` (100 MiB).

### Operating it
- **`sync_bigquery` failed** (alert, red task). PostgreSQL is already loaded
  and the watermark has moved; only the copy is behind. The failed day keeps
  its old fingerprint in `bigquery_sync_state`, so the next run copies it
  again. Look at the error first: a 403 means the service account lost a
  role; `quotaExceeded` means too many load jobs on the table today (limit
  1,500 per table per day).
- **What was copied, and when:**
  `SELECT event_date, row_count, synced_at, job_id FROM bigquery_sync_state
   ORDER BY event_date DESC LIMIT 10;`
- **Re-copy a range** (e.g. after the table was deleted):
  `python -m pipeline bigquery-sync --start-date 2026-12-01 --end-date 2026-12-23`.
  It runs one load job per day with rows.
- **Sandbox expiry.** BigQuery deletes a table 60 days after it was created,
  and a partition 60 days after its date. PostgreSQL still has everything; re-copy what you need
  with the command above (only the last 60 days can be kept).
- **New project or dataset.** `bigquery_sync_state` is per target table, so
  the new target is filled from zero by the next sync (within the lookback).
- **Querying it.** Every query must filter on `event_date` (the table
  requires it), e.g. `WHERE event_date = '2026-12-23'`. That keeps the bytes
  scanned, and so the cost, to the days asked for.

## Secrets
All come from `.env` (never committed). After changing one, recreate the
containers that use it: `docker compose up -d`. Changing `IP_HASH_KEY` changes
every future `ip_hash`, so hashes from before and after would no longer match
(ADR 0020); don't change it casually. Changing `AIRFLOW_FERNET_KEY` makes
Connections/Variables stored in the metadata DB unreadable (the pipeline's own
are environment variables, so they are not affected).
