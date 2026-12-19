# dags/

Airflow DAG files. They stay thin: each task calls a function from the
`pipeline/` package and passes it settings. All logic lives in `pipeline/`
so it can be unit-tested without Airflow (see `docs/adr/0001`).

Planned: `auth_events_incremental.py` (M5), `auth_events_daily_summary.py` (M7).
