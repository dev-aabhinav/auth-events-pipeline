date_utc: 2026-12-20T18:10:00Z
what: first end-to-end CLI run of M2 (migrate, then extract the last full 15-minute interval twice: first run has no watermark, so it uses the 24 h initial lookback)
commands: python -m pipeline migrate; python -m pipeline extract; python -m pipeline extract --run-id <same id>
traffic: simulator 'forever' (normal, 20 visits/min, seed 42) plus the M1 scenario runs; all data synthetic
machine: 4 vCPU, 15 GiB RAM, Linux 6.18.44-fc-v3140, Docker 29.9.3, Keycloak 26.8.3, PostgreSQL 18
note: functional check, not a performance measurement (single run)
