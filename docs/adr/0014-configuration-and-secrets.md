# 0014: Configuration from environment variables; no secrets in git

- Status: Accepted
- Date: 2026-12-19

## Context
The pipeline needs secrets: a Keycloak client secret, database passwords, the
IP-hashing key, and optionally a GCP service-account key. The repo is public.

## Decision
- All settings come from environment variables through one module,
  `pipeline/config.py`, which returns a frozen `Settings` object. Secrets have no
  defaults: missing ones stop the run at startup with one error naming all of
  them. Secrets are excluded from `repr` so they never appear in logs.
- `.env.example` documents every variable with `CHANGE_ME` for secrets; `.env`
  is git-ignored. In Airflow, secrets are provided as Airflow Connections and
  Variables (set from environment variables at container start) and the DAG
  turns them into a `Settings` object.
- GCP keys live outside the repo or in the git-ignored `secrets/` folder.
- The pipeline authenticates to Keycloak with a least-privilege service-account
  client (`view-events`, `view-users`), never with the admin password.

## Alternatives considered
- **Config file committed to the repo.** Rejected: secrets would end up in git.
- **A secrets manager (Vault, GCP Secret Manager).** Right for production;
  rejected for a local demo because it adds a service. Airflow supports secrets
  backends, so switching later is a configuration change.

## Consequences
New settings require changes in three places (config.py, `.env.example`, docs);
the test suite checks parsing and that secrets do not leak into `repr`.

## How I would explain this in an interview
"Configuration is read in one place and validated at startup. Secrets never
touch git, never have defaults and never appear in logs, and the extractor uses
a service account with only the two read roles it needs."
