# 0010: Grafana with provisioned dashboards

- Status: Accepted
- Date: 2026-12-19

## Context
The dashboard shows security views (logins per hour, failure rates, top failing
users, admin actions, suspicious-activity flags) and pipeline health (rows per
run, run time, quarantine share, duplicates skipped). It must come up with
`docker compose up` without clicking anything.

## Decision
**Grafana** (OSS) with the PostgreSQL data source. The data source and
dashboards are **provisioned from files in the repo** (`deploy/grafana/`), so the
dashboard is versioned in git and appears on first start.

## Alternatives considered
- **Metabase.** Friendlier for business users. Rejected: dashboards live in
  Metabase's own database; reproducing them from git needs API scripting.
- **Superset.** Powerful. Rejected: heavier to run and also stores dashboards in
  its database.
- **Streamlit.** Rejected: I would be writing a web app instead of a dashboard.
- **Looker Studio.** Rejected: cloud-only, cannot read a local PostgreSQL.

## Consequences
Time-series panels fit "per hour / per run" views naturally. Each panel is a
SQL query I can show and explain.

## How I would explain this in an interview
"I chose Grafana because I can provision dashboards as code: anyone who clones
the repo and runs compose gets the same dashboard, and changes are reviewed in
git like any other code."
