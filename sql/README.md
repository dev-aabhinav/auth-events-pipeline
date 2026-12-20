# sql/

PostgreSQL migrations, applied in file-name order by `python -m pipeline migrate`
(`pipeline/db.py`). Each file runs once, inside a transaction, and is recorded
in `schema_migrations`. Never edit a migration that has been applied: add a new
file. BigQuery SQL will live in `sql/bigquery/` (M6).
