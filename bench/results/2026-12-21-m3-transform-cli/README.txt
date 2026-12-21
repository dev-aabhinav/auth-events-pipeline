date_utc: 2026-12-21T07:50:00Z
what: first end-to-end CLI run of M3: apply migration 002, extract a fresh run, transform it (twice, to show the rerun is idempotent), and replay the M2 run (m2-check-1) from raw
commands: python -m pipeline migrate; python -m pipeline extract --run-id m3-check-1; python -m pipeline transform --run-id m3-check-1 --sample 2; python -m pipeline transform --run-id m3-check-1; python -m pipeline transform --run-id m2-check-1
data volume: m3-check-1 = 976 user + 8 admin events (24 h initial lookback; the simulator was stopped for part of that time); m2-check-1 = 1,396 user + 86 admin events
traffic: simulator 'forever' (normal, 20 visits/min, seed 42) plus the M1 scenario runs; all data synthetic
machine: 4 vCPU, 15 GiB RAM, Linux 6.18.44-fc-v3140, Docker 29.9.3, Keycloak 26.8.3, PostgreSQL 18, Python 3.13 venv (CI runs 3.12), pandas 3.1.2
result: 0 events quarantined in either run; after all commands quarantine_events held 0 rows
note: functional check, not a performance measurement (single run; the "seconds" fields are not benchmarks)
note: sample row 1 is the pipeline's own service-account login (CLIENT_LOGIN by pipeline-extractor); its username is null because Keycloak's user list excludes service-account users
raw output: output.txt
