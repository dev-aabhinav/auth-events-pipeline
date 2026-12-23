# sql/

PostgreSQL migrations, applied in file-name order by `python -m pipeline migrate`
(`pipeline/db.py`). Each file runs once, inside a transaction, and is recorded
in `schema_migrations`.

| File | Creates |
|---|---|
| `001_state_and_raw_landing.sql` | `pipeline_state` (watermark), `raw_events` (raw landing) |
| `002_quarantine.sql` | `quarantine_events` (events that failed validation) |
| `003_fact_and_runs.sql` | `fact_auth_events` (partitioned by day, default partition, indexes), `pipeline_runs` |
| `004_bigquery_sync_state.sql` | `bigquery_sync_state` (which version of each day was copied to BigQuery) |
| `005_summaries.sql` | The four summary tables (`summary_logins_hourly`, `summary_user_failures_daily`, `summary_admin_actions_daily`, `suspicious_activity`) and the read-only role `dashboard_reader` with its grants |

Never edit a migration that has been applied: add a new
file. Not migrations: `sql/summaries/` holds one `INSERT ... SELECT` per summary
table, run by `pipeline/summaries.py` on every rebuild; `sql/bigquery/` holds
BigQuery SQL.
