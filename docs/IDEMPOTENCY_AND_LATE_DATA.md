# Idempotency and late data

What the pipeline guarantees when things go wrong (retries, overlaps, crashes,
replays, late events), how, and which test proves each part. Decisions:
ADR 0017 (event key), 0018 (watermark), 0019 (raw landing), 0022 (upsert
policy), 0023 (transactions). All data is synthetic.

## The guarantee
**Every valid event ends up in `fact_auth_events` exactly once**, however
many times its window is read, a run is retried, or raw data is replayed;
and the watermark never claims more than what was committed.

Hostel analogy: copying a page into the register twice never makes two
entries, and the bookmark only moves in the same motion as the copying.

## How each piece contributes
| Mechanism | What it prevents | Where |
|---|---|---|
| Event key `<stream>:<id>` | Treating a re-read event as new | `pipeline/keys.py` |
| Raw pages replaced per run | Two copies of a retried run's responses | `raw_landing.land_pages` |
| Quarantine replaced per run | Two copies of a rerun's bad events | `quarantine.replace_quarantine` |
| Upsert with `IS DISTINCT FROM` | Duplicate rows; needless rewrites of identical rows | `load._upsert_statement` |
| Rows + watermark in one transaction | Bookmark ahead of the data (loss) or behind with half the rows | `load.commit_load` |
| Watermark moves only forward and only from a contiguous window | A backfill moving the bookmark back, or forward across unloaded time (ADR 0025) | `state.advance_watermark` |
| Autocommit + explicit blocks | "Committed" blocks that were only savepoints | `db.connect` |
| Staging table `ON COMMIT DROP` | Leftover staging data after a crash | `load.load_rows` |

```mermaid
sequenceDiagram
    participant R as run_load
    participant PG as PostgreSQL
    R->>PG: BEGIN
    R->>PG: create missing day partitions
    R->>PG: COPY rows into TEMP staging (ON COMMIT DROP)
    R->>PG: INSERT … ON CONFLICT DO UPDATE … WHERE content IS DISTINCT FROM
    R->>PG: watermark = window end, per stream, if forward and window start <= watermark
    R->>PG: COMMIT
    Note over R,PG: a crash before COMMIT discards ALL of it, and the rerun repeats it
```

## Failure scenarios
| What happens | Result | Proven by |
|---|---|---|
| Crash after partitions / staging / upsert / watermark update, before commit | Nothing kept: no rows, watermark unchanged, no staging table; rerun loads everything | `test_a_crash_at_any_step_keeps_nothing_and_a_rerun_completes` (4 checkpoints) |
| Process killed mid-load (`os._exit`, no cleanup) | Same: PostgreSQL drops the open transaction | `test_a_killed_process_mid_load_keeps_nothing` (2 checkpoints) |
| Admin stream fails after user pages landed | User pages stay committed | `test_raw_pages_of_a_finished_stream_survive_a_later_failure` |
| Same run loaded twice (Airflow retry) | 0 inserted, 0 updated, all unchanged; no row rewritten | `test_loading_the_same_run_twice_changes_nothing`; CLI run below |
| Consecutive runs overlap | Overlap rows counted as unchanged, never duplicated | `test_overlapping_runs_never_duplicate_an_event` |
| A replay after a transform change | Changed rows updated (and counted), first-load time kept | `test_changed_content_is_updated_and_counted` |
| A user deleted between two reads | Username kept, row unchanged | `test_a_username_is_not_erased_when_the_user_disappears` |
| Backfill of an old interval | Rows inserted into old partitions, watermark not moved back | `test_a_backfill_never_moves_the_watermark_back` |
| Backfill of a range *after* the watermark (gap before it) | Rows loaded; watermark kept, so the gap stays visible to the next run (ADR 0025) | `test_watermark_never_jumps_over_a_gap`, `test_backfill_step_does_not_jump_the_watermark_over_a_gap` |
| Airflow retries only the `load` task | Same raw pages reloaded; run ends `success` with the same attempt number | `test_load_failure_marks_run_failed_and_its_retry_succeeds` |
| A finished Airflow run is cleared and re-run | 0 inserted, all unchanged; attempt 2 | `test_rerunning_a_finished_run_changes_nothing` |
| Keycloak down for a while | Runs fail and are recorded as failed; the watermark stays; the next successful run's window starts at the old watermark and refills the gap | ADR 0018; `test_scheduled_run_reads_from_watermark_minus_overlap` |
| Failed run retried with the same run id | `pipeline_runs.attempt` increments; status ends `success` | `test_run_pipeline_records_failures_retries_and_success` |
| Invalid events in a window | Quarantined with reasons; good events load; watermark still moves | `test_quarantined_events_are_not_loaded_but_the_watermark_still_moves` |
| BigQuery copy of the same day twice (M6) | One copy: the load job replaces the partition (`WRITE_TRUNCATE`); an unchanged day isn't sent at all | `test_first_sync_copies_every_day_and_a_second_sync_copies_nothing`, `test_load_day_twice_still_holds_one_copy` |
| BigQuery load job fails | Fingerprint not recorded; the next sync copies the day again; days before it stay done | `test_a_failed_load_is_retried_by_the_next_sync` |
| Late event or backfill changes an already-copied day | Its fingerprint changes; only that day is copied again | `test_only_changed_days_are_copied_again` |

Each crash test was also run against a deliberately broken load (rows and
watermark in two transactions); the `watermark_moved` cases failed, as they
should (ADR 0023).

## Late data
An event is **late** when it becomes visible in Keycloak after a run has
already read past its timestamp. Keycloak stamps `time` before the request's
transaction commits (ADR 0015), so this is normal, usually by milliseconds.

| How late | Caught by |
|---|---|
| Up to the overlap (10 min, `EXTRACT_OVERLAP_MINUTES`) | The next scheduled run: its window starts at `watermark − overlap`. Proven by `test_a_late_event_found_in_the_overlap_is_loaded_into_its_own_day` (the event lands in its own, earlier day partition) |
| More than the overlap | Not by scheduled runs. The daily `reconcile_previous_day` task (M5) re-reads the whole previous UTC day as a backfill and inserts what was missed, idempotently; any other range: a backfill (RUNBOOK.md) |
| More than 7 days | Never: Keycloak has deleted it (event expiry, ADR 0015) |

BigQuery follows by itself: any change to a day (late event, reconciliation,
backfill) changes the day's fingerprint, and the next sync copies that day
again, as long as it is within `BIGQUERY_SYNC_LOOKBACK_DAYS` (30) (ADR 0026).

Summaries follow within the hour: every hour at :07, `auth_events_daily_summary`
deletes and re-inserts the last 3 days of every summary table and
`suspicious_activity` from the fact table, in one transaction (ADR 0027).
Rebuilding the same days twice gives identical rows (tested). A change older
than 3 days (a long backfill) needs a manual
`docker compose run --rm pipeline summaries --day D --days N` (RUNBOOK).

## Concurrency
Two loads at once (an overlapping backfill and a scheduled run):
- loads are serialised: every load takes the transaction-level advisory lock
  for partition creation first (`ensure_partitions`), so a second load waits
  until the first commits (this also rules out deadlocks between their
  upserts). The incremental DAG also has `max_active_runs=1`;
- `INSERT … ON CONFLICT` is safe for concurrent inserts of the same key (one
  waits for the other, then updates or skips);
- the watermark update keeps the larger end and refuses a window that starts after the stored value (ADR 0025);
- each session has its own temporary staging table;
- BigQuery syncs are serialised by a session advisory lock (`7_201_003`): two
  overlapping syncs could otherwise record a newer fingerprint for an older
  copy (`test_only_one_sync_at_a_time`).

## Evidence from a real run
`bench/results/2026-12-21-m4-load-cli/`: the first run inserted 1,888 events;
loading the same run again gave 0 inserted, 1,888 unchanged; replaying two
older runs from raw inserted only the events not loaded yet (1,482 new, and
984 unchanged); every key in the fact table is distinct; the default partition
is empty. Functional checks, not performance measurements.

`bench/results/2026-12-23-m5-airflow/` (Airflow): a scheduled run failed 3
times (a bug), then succeeded on try 4 after the fix; an
`airflow backfill create` over already-loaded intervals gave 0 inserted and
1,768 unchanged, with the watermark untouched; and a backfill of the gap left
by the ADR 0025 bug inserted 866 events.

`bench/results/2026-12-23-m6-bigquery/` (BigQuery copy, against a fake
BigQuery client): the live warehouse's 8,284 rows over 4 days were copied
with per-day counts equal to PostgreSQL and no duplicate keys, and a second
sync copied nothing. Real BigQuery: not measured yet.

## M8 measurements on real (synthetic) Keycloak data
All from `bench/results/2026-12-23-m8-measurements/`, checked against
Keycloak's own event tables by `bench/m8/reconcile.py` (every Keycloak event
must be loaded exactly once or quarantined):

- **Re-run of the same window, twice, on the live warehouse**
  (`rerun_same_window.txt`): 12:00–13:00 UTC on Dec 23, both runs gave 6,184
  extracted, 0 inserted, 6,184 unchanged. Afterwards the fact table held
  18,795 rows and 18,795 distinct keys: 0 duplicates.
- **Crash between load and watermark update, and at every other checkpoint**
  (`backfill_and_crash_{1,2,3}.txt`):
  - A child process loading 6,586 real events was killed with
    `os._exit(9)`:
    - after partition creation;
    - after staging;
    - after the upsert (before the watermark update);
    - after the watermark update (before commit).
  - Each time it kept nothing: 0 rows, no watermark, no staging table.
  - The next load inserted 6,586; one more load gave 6,586 unchanged; the
    reconcile found 0 duplicates and 0 missing.
  - Done 3 times. The integration tests for the same paths passed too
    (`crash_and_rerun_tests.txt`: 38 passed).
- **Late events** (`injected_late_*.json`, `inject_check_*.txt`,
  `late_repair_backfill.txt`, `late_summary_*.txt`): 5 valid logins per
  case, written into Keycloak after the watermark had passed their time
  (watermark 13:00):

  | Case | event_time | Incremental run (13:15, overlap from 12:50) | Repair |
  |---|---|---|---|
  | a | 12:58 | loaded, 17 min after the event time | – |
  | b | 12:37 | missed | backfill 12:30–12:45: 5 inserted, 611 unchanged |
  | c | Dec 21 09:20 | missed | backfill 09:00–10:00: 5 inserted, 1,257 unchanged |
  | d | Dec 19 22:20 | missed | backfill 22:00–23:00: 5 inserted, 1,206 unchanged |

  - The reconcile showed 20 missing before the repair and 0 after.
  - The watermark stayed at 13:15 through the backfills.
  - Summaries: the scheduled 14:07 rebuild (3-day lookback) moved Dec 21
    09:00 logins from 452 to 457. Dec 19 22:00 stayed at 51 until the manual
    `summaries --day 2026-12-19 --days 1`, which made it 56.
  - This is the designed limit: the overlap catches events up to 10 minutes
    late; later ones need a backfill. Summaries recompute only the lookback,
    so older days need a manual rebuild (RUNBOOK).
- **Backfill into an empty database** (`backfill_and_crash_{1,2,3}.txt`):
  - all 11,805 events Keycloak held up to 12:30 UTC on Dec 23 (one run per
    UTC day, 5 days) took 2.31–2.56 s over 3 runs;
  - the reconcile found 0 duplicates, 0 missing and 0 extra;
  - the same backfill again: 0 inserted, 11,805 unchanged.
- **BigQuery duplicates:** not measured yet. BigQuery is not connected; only
  the fake-client test from M6 exists.
