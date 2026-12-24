# Architecture Decision Records

One file per significant decision: context, decision, alternatives and why each
was rejected, consequences, and a short interview answer. A decision is changed
by writing a new ADR that supersedes the old one, never by silently editing it.

| # | Decision | Status |
|---|---|---|
| [0001](0001-repository-layout-and-thin-dags.md) | Repo layout; logic in `pipeline/`, DAGs stay thin | Accepted |
| [0002](0002-identity-server-keycloak.md) | Keycloak 26.8 as the event source | Accepted |
| [0003](0003-orchestration-airflow-3.md) | Apache Airflow 3.4 (not 2.x), LocalExecutor, TaskFlow | Accepted |
| [0004](0004-python-3-12.md) | Python 3.12 | Accepted |
| [0005](0005-transform-with-pandas.md) | Pandas for transforms | Accepted |
| [0006](0006-validation-custom-rules.md) | Custom Pandas validation rules + quarantine | Accepted (refined by 0021) |
| [0007](0007-local-warehouse-postgresql.md) | PostgreSQL 18, declarative partitioning by day | Accepted |
| [0008](0008-cloud-warehouse-bigquery.md) | BigQuery, partitioned + clustered, optional | Accepted (load method refined by 0026) |
| [0009](0009-summary-tables-sql-in-airflow.md) | Summary tables as plain SQL run by Airflow | Accepted |
| [0010](0010-dashboard-grafana.md) | Grafana with provisioned dashboards | Accepted |
| [0011](0011-testing-strategy.md) | pytest: unit with recorded fixtures, integration on Docker | Accepted |
| [0012](0012-ci-github-actions.md) | GitHub Actions CI | Accepted |
| [0013](0013-demo-hosting-local-compose.md) | Local Docker Compose + recorded demo | Accepted |
| [0014](0014-configuration-and-secrets.md) | Config from env vars / Airflow connections, no secrets in git | Accepted |
| [0015](0015-keycloak-events-api-behaviour.md) | Keycloak events API behaviour; page by time, not offset | Accepted (verified) |
| [0016](0016-event-simulator-design.md) | Event simulator: real endpoints, synthetic identities, seeded plans | Accepted (spike mode refined by 0028) |
| [0017](0017-event-key.md) | Event key: `<stream>:<keycloak id>`, hash fallback | Accepted |
| [0018](0018-watermark-and-extract-window.md) | Watermark = end of last loaded window; overlap; extract window | Accepted (refined by 0025) |
| [0019](0019-raw-landing-table.md) | Raw landing: one row per API response in PostgreSQL | Accepted |
| [0020](0020-privacy-ip-and-username-pseudonymisation.md) | Keyed-hash IPs and unmatched usernames; minimised details; 30-day raw retention | Accepted |
| [0021](0021-validation-rules-and-realm-check.md) | Validation rule set; realm check without view-realm; unknown users allowed | Accepted (refines 0006) |
| [0022](0022-upsert-policy.md) | Upsert: `ON CONFLICT DO UPDATE ... WHERE content IS DISTINCT FROM` | Accepted |
| [0023](0023-transactions-and-crash-safety.md) | Autocommit connections, explicit transaction blocks, one transaction per load | Accepted |
| [0024](0024-airflow-deployment-and-dag-design.md) | Airflow image with `--no-deps`, env-var Connections, data-interval timetable, extract → load tasks, retries and alerts | Accepted |
| [0025](0025-watermark-never-jumps-a-gap.md) | The watermark moves only forward and only from a contiguous window | Accepted (refines 0018) |
| [0026](0026-bigquery-copy-by-day-partition.md) | BigQuery is a copy of PostgreSQL: changed days found by fingerprint, each replaced with a `WRITE_TRUNCATE` load job (sandbox: no DML) | Accepted (refines 0008) |
| [0027](0027-summaries-suspicious-activity-and-dashboard.md) | Summaries rebuilt by day (3-day lookback, hourly, one transaction); sliding-window brute-force and spray rules; Grafana through a read-only role | Accepted |
| [0028](0028-spike-adds-people-not-speed.md) | A traffic spike is 10× the people at the normal per-person rate, not the same people 10× faster; rule thresholds unchanged | Accepted (refines 0016) |
| [0029](0029-public-demo-vm.md) | Public demo on one free Oracle VM: only a read-only, login-less Grafana is public; ports bound to 127.0.0.1; dashboard role timeout and connection cap | Accepted |

Planned, written in the milestone where they can be verified: none open.
