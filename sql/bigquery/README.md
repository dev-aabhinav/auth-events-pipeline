# BigQuery SQL

BigQuery is an optional copy of `fact_auth_events` (ADR 0008, ADR 0026). The
table itself is created from code (`pipeline/bigquery_sync.py`,
`ensure_table`), because its schema must match the PostgreSQL columns exactly
and a test checks that.

| File | Used by |
|---|---|
| `daily_counts.sql` | `python -m pipeline bigquery-check`: rows per day in BigQuery, compared with PostgreSQL |

No DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`) is used anywhere: the free
BigQuery sandbox does not allow it. Each day's partition is replaced by a load
job instead.
