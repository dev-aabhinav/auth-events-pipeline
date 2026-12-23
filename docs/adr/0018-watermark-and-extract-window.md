# 0018: Watermark, overlap window and the extract window

- Status: Accepted
- Date: 2026-12-20

## Context
Every 15 minutes the pipeline must read the events it hasn't loaded yet,
including events that became visible late, without gaps after failures and
without moving backwards during backfills.

## Decision
- **Watermark** (`pipeline_state`, one row per stream): the **end of the last
  window whose events were fully loaded**, e.g. 10:45 means "everything before
  10:45 that was visible when that run read it is loaded". It is not "the time
  of the last event seen": that would stand still during quiet periods and
  re-read growing windows.
- It moves only in the **load** transaction (M4), together with the rows, and
  only forward: `GREATEST(old, new)`. Extraction never moves it.
- **Extract window** for a run owning `[interval_start, interval_end)`
  (`pipeline/window.py`):
  `start = min(watermark, interval_start) - overlap`, `end = interval_end`.
  - normal run: `[10:30, 10:45)` reads `[10:20, 10:45)`;
  - after failed runs the older watermark widens the window, so gaps refill
    themselves;
  - backfill (`--backfill`, M5): the watermark is ignored and the window is the
    interval minus the overlap;
  - very first run (no watermark): reads `EXTRACT_INITIAL_LOOKBACK_HOURS`
    (default 24) back, so history from before the pipeline existed is loaded
    once.
- **Overlap** default 10 minutes (`EXTRACT_OVERLAP_MINUTES`). Events land late
  only by about one request's duration (ADR 0015), so 10 minutes is a wide
  margin; M8 measures the actual delay.
- Windows are half-open; Keycloak's inclusive `dateTo` gets `end - 1 ms`.
- All times are timezone-aware UTC; naive datetimes are rejected.

## Alternatives considered
- **Watermark = max event time loaded.** Rejected: it doesn't advance when
  nothing happens, and a single event with a skewed clock far in the future
  would make the pipeline skip everything before it.
- **No watermark, only Airflow's data interval.** Simple, but a failed run
  leaves a gap that is only fixed if someone clears and re-runs that interval.
  The watermark makes the next run cover it.
- **No overlap, rely on exact intervals.** Rejected: events stamped before a
  run but committed after it would be missed for good.
- **Advance the watermark at the end of extraction.** Rejected: a crash
  between extraction and load would move the bookmark past data that was never
  loaded.

## Consequences
- Each run re-reads 10 minutes it has already seen; deduplication by event key
  (ADR 0017) makes that harmless, and the loaders count "duplicates skipped".
- Events that become visible more than 10 minutes late are missed by the
  incremental path; the daily lookback recompute (M7) does not fix *missing*
  rows, only summaries. The runbook will describe re-running a wider window.

## How I would explain this in an interview
"The watermark is a bookmark: the end of the last window I fully loaded. Each
run starts from the earlier of the bookmark and its own interval, minus a
10-minute overlap for late events, so failed runs heal themselves and late events
are caught. The bookmark only moves forward, in the same transaction as the
load, so a crash can never move it past unloaded data, and a backfill can never
move it back."

## Note added 2026-12-21 (M4)
The "one transaction per stream" for raw pages only became true in M4: psycopg
connections were not autocommit, so those blocks were savepoints inside one
implicit transaction. Fixed by autocommit connections (ADR 0023), with a
regression test. The watermark is now moved by the load, in the same
transaction as the fact rows.

## Note added 2026-12-23 (M5)
`GREATEST` alone was not enough. In M5's first run, a backfill of a later day
moved the watermark forwards across 14 hours that were never loaded (866
events, recovered by a backfill). The watermark now moves only if the loaded
window starts at or before it: forward, and never across a gap. See ADR 0025.
The daily reconciliation of the previous day (M5) also catches events more
than 10 minutes late (RUNBOOK.md).
