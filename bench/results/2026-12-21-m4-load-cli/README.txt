date_utc: 2026-12-21T09:38:00Z (first block) and 2026-12-21T09:47:00Z (second block)
what: first end-to-end runs of M4 against the real warehouse: migration 003; a full run (extract, transform, validate, load); the same run loaded again; replays of the M2 and M3 runs from raw; a run whose interval had no traffic; then two short consecutive intervals to show the overlap re-read
commands: see output.txt (each command is printed before its output)
data volume: m4-check-1 = 1,888 events (24 h initial lookback); replays m2-check-1 = 1,482 events, m3-check-1 = 984 events; m4-check-3 = 337 events; m4-check-4 = 600 events (337 of them re-read in the overlap); fact table after all commands = 3,970 rows
traffic: simulator 'forever' (normal, 20 visits/min, seed 42) plus the M1 scenario runs; all data synthetic. The whole Docker stack was down from before 09:05 until about 09:37 UTC (daemon restart), which is why m4-check-2 (interval 09:15-09:30) found 0 events
machine: 4 vCPU, 15 GiB RAM, Linux 6.18.44-fc-v3140, Docker 29.9.3, Keycloak 26.8.3, PostgreSQL 18, Python 3.13 venv (CI runs 3.12), pandas 3.1.2
results: same run loaded twice -> 0 inserted, 1,888 unchanged; m4-check-4 -> 263 inserted, 337 unchanged; total rows = distinct keys = 3,970; default partition rows = 0; 0 events quarantined
note: functional check, not a performance measurement (single runs; the step_seconds values are not benchmarks)
raw output: output.txt
