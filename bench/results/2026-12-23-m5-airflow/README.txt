date_utc: 2026-12-23T07:27Z (first docker compose up with Airflow) to 2026-12-23T08:24Z (capture)
what: first runs of M5 under Airflow 3.4.1: scheduled 15-minute runs, retries of a failing run, an Airflow backfill over already-loaded intervals, a real failure (Keycloak stopped) ending in a webhook alert and self-healing on the next run, the daily maintenance DAG (first-start run and a manual run), manual triggers; plus the repair of the gap left by the watermark bug found here (ADR 0025)
commands: see output.txt (each command is printed before its output; commands run earlier in the session are copied with their printed output at the end)
data volume: scheduled runs 0 / 553 / 1,234 / 913 events; Airflow backfill 4 runs, 1,768 events (all already loaded); repair backfill 1,428 events (866 new); fact table after all runs = 6,545 rows = 6,545 distinct keys; default partition 0 rows
traffic: simulator 'forever' (normal, 20 visits/min, seed 42), started with the stack at about 07:27Z; Keycloak stopped 07:50:26Z to 08:11Z on purpose; all data synthetic
machine: 4 vCPU, 15 GiB RAM, Linux 6.18.44-fc-v5705, Docker 29.9.3, Airflow 3.4.1 (apache/airflow:3.4.1-python3.12 + pipeline package), Keycloak 26.8.3, PostgreSQL 18; tests from a Python 3.13 venv (CI runs 3.12)
results:
  - first scheduled run failed 3 times with the pendulum/timedelta bug, then succeeded on try 4 after the fix (pipeline_runs.attempt = 4)
  - Airflow backfill (run type backfill detected): 0 inserted, 1,768 unchanged, watermark not moved
  - watermark bug: on first start the maintenance DAG's reconciliation moved the watermark from 2026-12-21 09:46 to 2026-12-23 00:00; a backfill of the skipped range inserted 866 events; fixed by ADR 0025
  - Keycloak stopped: run tries started 08:00:00, 08:01:41, 08:04:14, 08:08:48 (exponential backoff); the final failure posted the alert to the webhook (text in output.txt) and recorded the error in pipeline_runs; the next run read [07:35, 08:15) and inserted 409 rows (504 unchanged)
  - first-start health check correctly failed (watermark 2,742 min behind after two days with the stack down); after the fixes a manual maintenance run passed all three tasks
  - manual triggers have no data interval / logical date in Airflow 3 (KeyError); fixed: they own the last full 15-minute interval before run_after
  - tests on the final code: 261 passed, 1 skipped (host); 7 passed (DAG tests inside the image)
note: functional check, not a performance measurement (single runs; step_seconds and retry timings are not benchmarks)
raw output: output.txt
