# 0007: PostgreSQL 18 with declarative partitioning by day

- Status: Accepted
- Date: 2026-12-19

## Context
The local warehouse must support: an idempotent upsert keyed by event key,
updating the watermark in the same transaction as the load, partitions by
event date (cheap date-range queries, cheap retention), and serving a
dashboard.

## Decision
**PostgreSQL 18** (also the version Keycloak 26.8 tests with and one Airflow 3.4.1
supports). `fact_auth_events` is **range-partitioned by event date, one
partition per day** (declarative partitioning). The primary key includes the
partition key (`event_date`, `event_key`), because PostgreSQL requires unique
constraints on partitioned tables to include the partition columns.

Separate containers for the Keycloak DB, the Airflow metadata DB and the
warehouse, so each concern is isolated (small memory cost).

## Alternatives considered
- **DuckDB.** Excellent for analytics. Rejected: single writer file, no server
  for Grafana and Airflow to share, and fewer transactional patterns to show.
- **ClickHouse.** Very fast analytics. Rejected: deduplication is eventual
  (ReplacingMergeTree) and there are no multi-statement transactions of the kind
  I need for "load + watermark in one transaction".
- **One PostgreSQL server for everything.** Rejected: mixing Airflow's metadata
  with warehouse data blurs the demo; separate services show the separation.

## Consequences
- Partitions must exist before rows arrive: the load step creates missing
  daily partitions (idempotently) before inserting. A default partition catches
  anything outside known ranges so a load never fails on a missing partition.
- Because the key includes `event_date`, event_date must be derived
  deterministically from the event time (UTC) so a re-run computes the same key.

## How I would explain this in an interview
"Postgres gives me real transactions, so the load and the watermark update
commit together or not at all. Daily partitions mean queries for a date range
touch only those days, and retention is dropping a partition, not a huge DELETE."
