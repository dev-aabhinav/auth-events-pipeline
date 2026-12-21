# sql/

PostgreSQL migrations, applied in file-name order by `python -m pipeline migrate`
(`pipeline/db.py`). Each file runs once, inside a transaction, and is recorded
in `schema_migrations`.

| File | Creates |
|---|---|
| `001_state_and_raw_landing.sql` | `pipeline_state` (watermark), `raw_events` (raw landing) |
| `002_quarantine.sql` | `quarantine_events` (events that failed validation) |
| `003_fact_and_runs.sql` | `fact_auth_events` (partitioned by day, default partition, indexes), `pipeline_runs` |
 Never edit a migration that has been applied: add a new
file. BigQuery SQL will live in `sql/bigquery/` (M6).
