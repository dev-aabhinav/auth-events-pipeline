# dags/

Airflow DAG files. They stay thin: each task reads Airflow's context (the run's
data interval, run id, run type) and calls a function from the `pipeline/`
package. All logic lives in `pipeline/` so it can be unit-tested without
Airflow (ADR 0001, ADR 0024).

| File | What |
|---|---|
| `auth_events_incremental.py` | Every 15 minutes: `extract` → `load` for the run's data interval, then `sync_bigquery` (copies changed days; skipped without a BigQuery project) |
| `auth_events_daily_summary.py` | Hourly at :07 UTC: rebuild the last 3 days of the summary tables and `suspicious_activity` (one task) |
| `auth_events_maintenance.py` | Daily 00:30 UTC: reconcile yesterday, health check, 30-day retention |
| `_shared.py` | Settings from Airflow Connections/Variables, retry defaults, the failure-alert callback |
| `.airflowignore` | Stops Airflow parsing `_shared.py` as a DAG file |

Airflow puts this folder on `sys.path`, which is why the DAGs can
`import _shared`.
