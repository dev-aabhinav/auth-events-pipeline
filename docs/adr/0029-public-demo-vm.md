# 0029: A public demo on one free VM, with only a read-only Grafana exposed

- Status: Accepted
- Date: 2026-12-24

## Context
- The project should be viewable without cloning it: a link a reviewer
  can open.
- The whole stack (Keycloak, Airflow, three PostgreSQL databases, Grafana and
  the simulator) used 2.8 GB of memory on the development machine. Images
  and build cache need about 7 GB of disk.
- Brief rule: nothing that costs money without approval. The owner chose
  Oracle Cloud's Always Free tier: Ampere A1, 2 OCPUs and 12 GB, checked on
  Oracle's own page on 2026-12-24.
- The stack holds admin consoles (Keycloak, Airflow) that must not face the
  internet, and Grafana's default login would invite password guessing.

## Decision
- **One VM, the same Compose file.**
  - `deploy/vm/cloud-init.yaml` runs `deploy/vm/setup.sh` at first boot.
  - The script installs Docker from Ubuntu's own packages, clones the repo,
    generates `.env` and runs `docker compose up -d --build`.
  - Running it again updates the code and keeps `.env`.
- **Secrets are generated on the VM** by `deploy/vm/make_env.py`. They are
  never typed, copied or committed, and an existing `.env` is never
  overwritten, because the databases keep their first passwords.
- **Only Grafana is public**, as an anonymous Viewer:
  - the login form, password login and basic auth are all off, so there is
    no password to guess;
  - Keycloak, Airflow and the warehouse publish on 127.0.0.1 only, and are
    reached through an SSH tunnel.
- **Bind addresses, not only firewalls.** Docker's published ports bypass
  host firewalls such as ufw, so every port now defaults to 127.0.0.1 in
  `docker-compose.yml`, on laptops too. Grafana's bind address is a separate
  setting.
- **Limits on the dashboard role** (migration 006). A Viewer can send its
  own SELECT through Grafana's query API. The role already can't read raw
  IPs or typed usernames (migration 005). On top of that:
  `statement_timeout = 5s`, at most 10 connections.
- **Container logs are capped** at 3 × 10 MB per container.

## Alternatives considered
- **Hetzner CX23, about €6 a month**: reliable, but costs money and 4 GB is
  tight. Rejected by the owner in favour of the free tier.
- **GCP's free e2-micro**: 1 GB of memory, too small for the measured 2.8 GB.
- **Grafana "shared dashboards"** (only the dashboard's own queries, no
  free-form SQL): safer in principle, but it is set up by an admin through
  the UI or API rather than provisioned from git. The role limits cover the
  free-form SQL risk instead.
- **TLS with a domain and a reverse proxy**: no login and no secrets cross
  the public port, so plain HTTP is acceptable for a read-only demo of
  synthetic data. Admin traffic goes through SSH. Worth adding if logins are
  ever made public.

## Consequences
- **Verified on the development machine** (Ubuntu 24.04 x86-64, Compose
  2.40.3, the version Ubuntu 24.04 ships), 2026-12-24, from a fresh clone:
  - only Grafana was published on 0.0.0.0;
  - an anonymous visitor saw the dashboard; Explore redirected back;
  - admin and write APIs answered 403;
  - logging in with the real admin password was refused, the same as a
    wrong one;
  - a `SELECT pg_sleep(30)` sent anonymously was cancelled after 5.0 s;
  - `raw_events` was denied;
  - the simulator seeded 600 people, and the first run with data loaded 867
    events.
- **Arm**: both of the project's own images built for arm64, and their
  Python stacks imported, under QEMU emulation. The base images all publish
  arm64 variants.
- **Not verified**: a real Oracle VM (cloud-init at first boot, Oracle's
  network rules, the full stack on Arm hardware).
- **Not measured yet**: setup time, and resource use on the VM.
- Oracle may reclaim an Always Free VM that stays under 20% CPU, network and
  memory for 7 days. The stack's 2.8 GB is about 23% of 12 GB on the
  development machine, unmeasured on the VM.
- Anyone can read the dashboard's synthetic data and run bounded SELECTs on
  the granted tables. That is acceptable for invented data; for real data,
  the dashboard would sit behind a login.

## How I would explain this in an interview
"The demo runs on a free Arm VM, set up by a cloud-init script that
generates every secret on the machine itself. Only Grafana is public, as a
read-only anonymous viewer with every login method switched off. The admin
consoles listen on localhost and I reach them through an SSH tunnel. Two
details I'm glad I checked: Docker's published ports bypass host firewalls
like ufw, so I bind them to 127.0.0.1 instead of trusting the firewall; and
a Grafana viewer can send arbitrary SQL through the data source. So the
dashboard's database role can only read summary tables, gets a 5-second
statement timeout and at most 10 connections, and I tested that a 30-second
query is cancelled at 5."
