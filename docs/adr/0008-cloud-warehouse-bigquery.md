# 0008: BigQuery as the optional cloud warehouse

- Status: Accepted (sandbox limits to be verified in M6 before any use)
- Date: 2026-12-19

## Context
The brief asks for a cloud warehouse load with the same idempotency guarantee,
on a free tier, enabled only when credentials are configured.

## Decision
**BigQuery**: load each batch into a staging table, then `MERGE` into
`fact_auth_events` **partitioned by event date and clustered by realm and event
type**. Skipped entirely unless `BIGQUERY_PROJECT` and
`GOOGLE_APPLICATION_CREDENTIALS` are set (`Settings.bigquery_enabled`).

Open points I must verify against Google's current documentation in M6, and ask
Abhinav before anything that could cost money:
- My understanding is that the BigQuery **sandbox** (no billing account) applies
  a 60-day default expiration to tables and partitions and does **not allow DML**
  (INSERT/UPDATE/DELETE/MERGE). If that is still true, MERGE needs billing
  enabled (the monthly free tier for queries and storage still applies), or a
  fallback that avoids DML: rebuild the affected date partitions with a query job
  that writes to a partition with `WRITE_TRUNCATE`.
- Current free-tier quotas for queries and storage.

## Alternatives considered
- **Snowflake.** Rejected: trial credits expire after a fixed period; no lasting
  free tier.
- **Redshift.** Rejected: free trial is time-limited and needs cluster or
  serverless setup that costs money afterwards.
- **Databricks.** Rejected: free edition exists but is a lakehouse platform,
  much more than needed to show a partitioned, clustered MERGE.

## Consequences
- Two warehouses must produce the same rows; tests compare counts and keys.
- Partition filters must be used in queries; M6 measures bytes scanned with and
  without them.

## How I would explain this in an interview
"BigQuery shows the same idempotency idea on a columnar cloud warehouse: stage
the batch, then MERGE on the event key, so re-runs update nothing and insert
nothing new. Partitioning by date and clustering by realm and event type keeps
the bytes scanned, and therefore the cost, low."
