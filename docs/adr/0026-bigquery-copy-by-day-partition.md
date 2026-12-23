# 0026: BigQuery is a copy of PostgreSQL, replaced one day partition at a time

- Status: Accepted. Real BigQuery run: not measured yet (no project connected)
- Date: 2026-12-23
- Refines: 0008 (BigQuery as the optional cloud warehouse)

## Context
ADR 0008 planned "load each batch into a staging table, then `MERGE`". It also
listed open points to verify in M6 before anything could cost money. On
2026-12-23, Google's documentation said:

- **Sandbox (no billing account, no card):**
  - DML statements are not supported, MERGE included; they fail with
    `billingNotEnabled`.
  - Streaming inserts are not supported.
  - Every table, view and partition expires after 60 days.
  - Storage has a lifetime limit of 10 GiB, not refunded when data is deleted.
  - Queries get 1 TiB per month.
- **Free tier, with billing enabled:** 1 TiB of queries and 10 GiB of storage
  per month. On-demand queries cost $6.25 per TiB after that.
- **Load jobs:** batch loads use a shared slot pool and are not billed as
  queries. The default is 1,500 load jobs per table per day, counting failed
  jobs. They are allowed in the sandbox.
- **JSON loads:** newline-delimited JSON. A DATE is `YYYY-MM-DD`. A TIMESTAMP
  has a dash-separated date and a colon-separated time; without a time zone it
  is read as UTC.

Abhinav chose the **sandbox**: no billing account and nothing that can charge
money. MERGE is therefore not available.

## Decision
**PostgreSQL stays the source of truth. BigQuery holds a copy of
`fact_auth_events`, and each changed day is copied again whole.**

1. **Table.** `PROJECT.DATASET.fact_auth_events`, created from code
   (`ensure_table`).
   - Partitioned by `event_date` (DAY), clustered by `realm, event_type`.
   - `require_partition_filter = true`, so a query without a date filter is
     rejected instead of scanning every day.
   - Same columns as PostgreSQL. `details` is a STRING holding JSON text, not
     BigQuery's JSON type: `JSON_VALUE()` reads both, and a string avoids
     JSON-type loading rules we have not verified on real BigQuery yet.
2. **What changed.** A fingerprint per day:
   `md5(string_agg(event_key || '|' || epoch_microseconds(updated_at) ORDER BY event_key))`.
   - The load sets `updated_at` only on real changes (ADR 0022), and rows are
     never deleted, so the fingerprint changes exactly when the day changes.
   - `bigquery_sync_state` (migration 004) stores the fingerprint last copied,
     per target table and day.
   - A day is copied when its fingerprint differs. Only days since
     `today − BIGQUERY_SYNC_LOOKBACK_DAYS` (default 30) are checked.
3. **Copy.**
   - Read the day's rows and its fingerprint in one REPEATABLE READ snapshot.
   - Serialise to NDJSON (UTC timestamps without a zone).
   - Run a load job into `table$YYYYMMDD` with `WRITE_TRUNCATE`, which replaces
     exactly that partition, atomically. `max_bad_records = 0`.
   - Check `output_rows` equals the rows sent.
   - Then store the fingerprint.
4. **When.**
   - The Airflow task `sync_bigquery` runs after `load` every 15 minutes. It is
     skipped when `BIGQUERY_PROJECT` is empty.
   - The CLI `python -m pipeline bigquery-sync [--start-date --end-date]`
     re-copies days on request.
   - `bigquery-check` compares rows per day; its query is capped with
     `maximum_bytes_billed`.
5. **One sync at a time.** A session advisory lock (`7_201_003`) is held for
   the whole sync. Two overlapping syncs could otherwise finish in the wrong
   order and record a newer fingerprint for an older copy.

Plain English: the warden photocopies a day's register book whenever it
changed, and the new photocopy replaces the old one. A note says which
version of each book was copied last.

## Alternatives considered
- **Enable billing; staging table + `MERGE` (ADR 0008's plan).** It would
  touch only the changed rows, and our volume would very likely stay within
  the free tier. Rejected for now: it needs a billing account, which
  Abhinav did not want for a demo. The switch is small: the same change
  detection, with the load replaced by staging + MERGE.
- **Append each batch to BigQuery and de-duplicate in a view.** The table
  grows with every overlap re-read and every retry, every query pays for
  duplicates, and the view's `QUALIFY ROW_NUMBER()` must scan more.
  Rejected: idempotency should be in the table, not in every query.
- **Streaming inserts or the Storage Write API.** Not allowed in the sandbox,
  and at-least-once by default. Rejected.
- **Choosing days by the run's extract window instead of a fingerprint.** A
  failed copy would be lost once the watermark moved on, and backfills or
  the daily reconciliation would need their own copy logic. Rejected:
  fingerprints make every route that changes data (load, backfill, repair)
  reach BigQuery the same way.
- **Copying the whole table every time.** Simple, but load jobs and partition
  rewrites grow with history. With 30 days that is about 30 load jobs per
  run, or 2,880 a day, over the 1,500-per-table limit. Rejected.

## Consequences
- **Idempotent and self-healing.**
  - Copying a day twice leaves one copy.
  - A failed load job leaves the old fingerprint, so the next sync (15 minutes
    later) copies the day again.
  - A crash after the load but before the state update re-copies the same
    rows (harmless).
- **Late data, backfills and repairs reach BigQuery automatically**, as long
  as the changed day is within the lookback.
- **Load jobs per day:** about 96 for "today", plus "yesterday" around
  midnight and for late events. That is well under 1,500 per table. A
  backfill of many days uses one job per day.
- **Sandbox limits.**
  - Partitions and tables older than 60 days are deleted by BigQuery, so the
    copy holds at most the last 60 days. PostgreSQL keeps everything.
  - If BigQuery deletes the table, the next sync re-creates it, but only
    changed days are copied. Run `bigquery-sync --start-date ... --end-date ...`
    to fill it again (RUNBOOK).
- **The day is the unit.** Each copy re-sends the whole day. The largest day
  so far had 3,448 rows; all 8,284 rows were 6.7 MB of NDJSON
  (`bench/results/2026-12-23-m6-bigquery/`). That is fine at this volume. At millions of rows a
  day, staging + MERGE (with billing) or hourly partitions would be better
  (SYSTEM_DESIGN, M9).
- **BigQuery lags PostgreSQL** by one task in normal operation (load-job time
  on real BigQuery: not measured yet), and until the next successful sync
  after a failure.
- **Not yet verified against real BigQuery:**
  - that the NDJSON payload is accepted;
  - load-job timings;
  - bytes scanned with and without the partition filter.
  All three are "not measured yet". Tests check the request we would send
  (`LoadJobConfig.to_api_repr()`) and everything on the PostgreSQL side.

## How I would explain this in an interview
"Postgres is the source of truth; BigQuery is a copy, partitioned by day. The
free sandbox doesn't allow MERGE, so instead of merging rows I replace whole
day partitions with a load job using WRITE_TRUNCATE on `table$YYYYMMDD`. That
is atomic and idempotent by construction. To know which days to replace, I
keep a fingerprint per day: an md5 over each key and the time it last really
changed. A day is re-copied exactly when its fingerprint differs from the one
I copied. So a failed copy, a late event or a backfill all reach BigQuery by
the same path, on the next run. With billing on, I'd keep the change
detection and swap the load for staging + MERGE."
