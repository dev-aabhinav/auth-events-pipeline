# 0022: Upsert policy: `ON CONFLICT DO UPDATE ... WHERE content IS DISTINCT FROM`

- Status: Accepted
- Date: 2026-12-21

## Context
Every run re-reads its overlap (10 minutes, ADR 0018), and Airflow retries and
manual replays reload whole runs. So the load sees many events that are already
in `fact_auth_events`. The conflict key is `(event_date, event_key)`
(ADR 0007, ADR 0017). The question is what to do when a key already exists.

The Keycloak event itself never changes, but **our row for it can**:
- a transform fix or a new derived field, replayed from raw (the reason raw
  exists, ADR 0019);
- the username from the user lookup (a renamed user);
- a re-read where the user has been deleted in between: the lookup has no
  username any more.

## Decision
```sql
INSERT INTO fact_auth_events AS f (...) SELECT ... FROM stage_fact_auth_events
ON CONFLICT (event_date, event_key) DO UPDATE
   SET <content columns> = EXCLUDED.<...>,
       username = COALESCE(EXCLUDED.username, f.username),
       run_id = EXCLUDED.run_id, updated_at = now()
 WHERE (f.<content columns>) IS DISTINCT FROM (<new values>)
```
- A new key is inserted.
- An existing key is updated **only if a content column really changed**.
  `IS DISTINCT FROM` compares NULLs as values (NULL vs NULL = not distinct),
  unlike `<>`.
- An identical re-read writes nothing: no new row version, no dead tuple, no
  index churn, `updated_at` and `run_id` untouched.
- `username` is never erased by a later read that lacks it.
- `run_id` = the run that inserted or last *changed* the row; `loaded_at` = first
  insert; neither is part of the comparison.
- Counts: keys already present before the upsert can only be updated or
  unchanged; the statement's `RETURNING` rows are inserts plus updates. So
  inserted = staged − existing, updated = returned − inserted, unchanged = the
  rest. Stored per run in `pipeline_runs`.

## Alternatives considered
- **`ON CONFLICT DO NOTHING`.** Simplest, never rewrites. Rejected: a replay
  after a transform fix could never correct rows already loaded; fixing would
  need manual deletes. It throws away the main benefit of keeping raw data.
- **`DO UPDATE` without the `WHERE`.** Always correct, but every overlap
  re-read (roughly 10 of every 25 minutes read) rewrites identical rows:
  PostgreSQL's MVCC writes a new row version each time, leaving dead tuples
  for VACUUM, rewriting indexes, and making `updated_at` meaningless.
- **Delete the window, then insert ("delete-insert").** Common in warehouses
  without upserts. Rejected here: a window's delete would also remove late
  events a previous run loaded that aren't in this read, and it rewrites
  everything every time.
- **`MERGE`** (PostgreSQL 15+). Equivalent power, and what the BigQuery load
  will use (M6). Rejected for PostgreSQL because `INSERT ... ON CONFLICT` is
  safe under concurrent inserts of the same key, while `MERGE` can fail with a
  unique violation when two sessions insert the same new key at once.

## Consequences
- Counting "unchanged" vs "updated" makes the overlap visible in metrics:
  a healthy incremental run shows inserts for new events and unchanged rows for
  its overlap; unexpected updates point at a transform change.
- The comparison covers all content columns; adding a column to the fact table
  means adding it to `FACT_COLUMNS`, and the comparison follows automatically.
- `username` is "the name at the last load that knew it", not "the current
  name". Current names belong in a user dimension (out of scope).
- Found while building: the popular `RETURNING (xmax = 0)` trick for telling
  inserts from updates is rejected by PostgreSQL on partitioned tables
  ("cannot retrieve a system column in this context"), hence the
  count-before approach.

## How I would explain this in an interview
"My load is an upsert, but it only updates a row if its content actually
changed. Re-reading the overlap is free: identical rows aren't rewritten, so
there's no table bloat and `updated_at` stays meaningful. And a replay after
a transform fix does correct old rows, which `DO NOTHING` couldn't."
