# Runbook

How to operate the pipeline: start it, see what it is doing, and handle each
kind of failure. Commands run from the repo root. `psql` below means:

```bash
docker compose exec warehouse-db psql -U pipeline -d warehouse
```

All data is synthetic (ADR 0016).

## Start, stop, look around
```bash
cp .env.example .env              # replace every CHANGE_ME (see the comments for generators)
docker compose up -d --build      # whole stack; Airflow DAGs start unpaused
docker compose ps                 # every service "healthy"; *-init / pipeline-migrate "Exited (0)"
docker compose down               # stop (volumes keep all data)
```

| What | Where |
|---|---|
| Airflow UI | http://localhost:8081 (`AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD`) |
| Keycloak admin console | http://localhost:8080 (`admin` / `KC_BOOTSTRAP_ADMIN_PASSWORD`) |
| Warehouse | `localhost:5433`, database `warehouse`, user `pipeline` |

After changing `pipeline/` code, rebuild: `docker compose up -d --build`.
DAG files in `dags/` are re-parsed automatically.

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

The same from the command line, for one arbitrary range:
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

## Secrets
All come from `.env` (never committed). After changing one, recreate the
containers that use it: `docker compose up -d`. Changing `IP_HASH_KEY` changes
every future `ip_hash`, so hashes from before and after would no longer match
(ADR 0020); don't change it casually. Changing `AIRFLOW_FERNET_KEY` makes
Connections/Variables stored in the metadata DB unreadable (the pipeline's own
are environment variables, so they are not affected).
