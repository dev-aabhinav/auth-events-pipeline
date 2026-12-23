M6: BigQuery copy (sandbox-compatible). Functional checks, not performance measurements.

Date:     2026-12-23 (UTC)
Machine:  4 vCPU, 15 GiB RAM, Linux 6.18, Docker 29.9.3 (cloud container)
Data:     synthetic only (simulator users, fake names); 8,284 fact rows over
          4 days at the time of the functional run
Versions: google-cloud-bigquery 3.47.1 (host venv and Airflow image)

What was run (raw output in output.txt):
  1. ruff, ruff format --check, mypy; pytest (unit); pytest -m integration;
     the 10 BigQuery integration tests verbosely.
  2. DAG integrity tests inside the rebuilt Airflow image (8 tests).
  3. Three mutation checks on pipeline/bigquery_sync.py: each must make a
     test fail (fingerprint without updated_at, lock never released,
     WRITE_APPEND instead of WRITE_TRUNCATE).
  4. docker compose up -d: the pipeline-migrate service applied migration 004.
  5. Scheduled run 09:15Z with BigQuery not configured: extract and load
     succeeded, sync_bigquery was skipped with its reason.
  6. The CLI refusing bigquery-sync without configuration (exit 1).
  7. fake_sync.py: sync_bigquery over the live warehouse's real rows, with
     FakeBigQuery (tests/unit/fakes.py) standing in for Google. Then the
     state table was reset, because the target was not a real table.

What is NOT measured (no Google Cloud project is connected yet):
  - Any real BigQuery call: dataset/table creation, load-job durations,
    bytes scanned with and without the partition filter, storage used.
  - The NDJSON payload is accepted by real BigQuery. The formats follow
    Google's documented rules for JSON loads (ADR 0026), but only a real run
    proves it. Status: not measured yet.
The "BigQuery" section of docs/RUNBOOK.md produces those numbers; they go in a
new dated folder, never into this one.
