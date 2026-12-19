date_utc: 2026-12-19T21:53:14Z
command: python bench/keycloak_api_survey.py
keycloak: keycloak/keycloak:26.8.3 (start-dev, PostgreSQL 18)
traffic: simulator 'forever' (normal, 20 visits/min, seed 42) since stack start + one run each of brute-force (1 min), admin (seed 7), spike (1 min); all data synthetic
machine: 4 vCPU, 15 GiB RAM, Linux 6.18.44-fc-v3140, Docker 29.9.3
