# 0019: Raw landing in a PostgreSQL table

- Status: Accepted
- Date: 2026-12-20

## Context
Every API response must be stored unchanged before any transformation, so any
run can be replayed: after a transform bug fix, a validation rule change, or
after Keycloak has expired the events (7 days).

## Decision
Table `raw_events` in the warehouse: **one row per HTTP response** (a page or a
tie request), with the run id, stream, window, page kind and number, the exact
request parameters, the event count, the response body as `jsonb`, and when it
was fetched. Each stream's pages are inserted in one transaction. A retry of
the same run id deletes that run's earlier pages first
(`UNIQUE (run_id, stream, page_number)` guards it). Replay =
`read_pages(run_id, stream)` → `events_from_pages`, the same function the live
path uses.

## Alternatives considered
- **JSON files on disk (or object storage like GCS/S3).** The usual choice at
  scale: cheap, immutable, easy to keep for years. Rejected for now: one more
  storage system to run locally, and file writes are not transactional with the
  database. Moving to object storage is the scaling path (SYSTEM_DESIGN.md).
- **One row per event** instead of per response. Rejected: the point is to keep
  what the API returned *as returned*, including page boundaries and tie
  requests, so a paging bug could be diagnosed later.
- **No raw layer; transform straight from the API.** Rejected: no replay, and
  Keycloak's 7-day expiry would make history unrecoverable.

## Consequences
- Raw payloads contain **raw IP addresses** and usernames (synthetic here, but
  personal data in a real deployment). The privacy ADR (M3) sets a retention
  period for `raw_events` and where IPs get hashed.
- Storage grows by about the size of the API responses; the `fetched_at` index
  makes retention deletes cheap.
- Tie requests duplicate some rows inside `raw_events` (the M2 CLI run landed
  1,409 rows for 1,396 unique events), by design.

## How I would explain this in an interview
"Before transforming anything I store each API response exactly as received,
tagged with the run and window. If I find a bug in a transform next week, I
replay from raw instead of asking the source again, which matters because
Keycloak deletes events after seven days."

## Note added 2026-12-21 (M3)
ADR 0020 sets the raw retention to 30 days (daily delete from M5); IPs are
hashed in the transform, so they never leave the raw layer and the
quarantine table.

## Note added 2026-12-21 (M4)
The "one transaction per stream" for raw pages only became true in M4: psycopg
connections were not autocommit, so those blocks were savepoints inside one
implicit transaction. Fixed by autocommit connections (ADR 0023), with a
regression test. The watermark is now moved by the load, in the same
transaction as the fact rows.
