# 0025: The watermark never moves across a gap

- Status: Accepted
- Date: 2026-12-23
- Refines: 0018 (watermark and extract window)

## Context
ADR 0018 defined the watermark as "the end of the last window whose events
were fully loaded". It moved with `GREATEST(old, new)`, so a backfill could
never move it backwards. Nobody had asked whether a backfill could move it
**forwards across time that was never loaded**.

It can, and M5's first `docker compose up` did exactly that:

1. The last real load (M4) had left the watermark at 2026-12-21 09:46.
2. When the maintenance DAG started, it reconciled the previous day as a
   backfill: window `[Dec 21 23:50, Dec 23 00:00)`.
3. The load set the watermark to `GREATEST(Dec 21 09:46, Dec 23 00:00)` =
   Dec 23 00:00.
4. The next scheduled run read from `Dec 23 00:00 - 10 min`. The 14 hours
   `[Dec 21 09:46, Dec 21 23:50)` were never read, and nothing would ever read
   them again. A backfill of that gap later found **866 events** in it
   (`bench/results/2026-12-23-m5-airflow/`).

The same thing would happen if the daily reconciliation ran while the
15-minute DAG was failing, or if anyone ran a backfill of a recent range during
an outage.

## Decision
`advance_watermark(conn, stream, window, run_id)` moves the watermark to
`window.end` only if both are true:

1. **forward:** `window.end > watermark`;
2. **contiguous:** `window.start <= watermark`, so the window begins at or
   before the bookmark and leaves no hole behind it.

Otherwise it keeps the stored value. With no watermark yet, the first loaded
window sets it. Scheduled windows always start at
`min(watermark, interval_start) - overlap`, so they always pass rule 2. Only
backfills can fail it, and for them, keeping the watermark is right.

This is done in SQL, in the same transaction as the rows: the `WHERE` clause
of `ON CONFLICT DO UPDATE`. `updated_by_run` now changes only when the value
actually moves, so it names the run that last advanced the bookmark.

## Alternatives considered
- **Never let backfills touch the watermark.** Simple, but too strict: a
  backfill that starts at or before the watermark and runs past it (for
  example, catching up after a long outage) really has loaded everything up to
  its end, and moving the bookmark saves the next run from re-reading it.
- **Track a set of loaded ranges and merge them.** Exact, but it replaces one
  timestamp with an interval set. That's complexity this pipeline doesn't
  need, since scheduled runs always load contiguous time.
- **Reconcile only when the watermark is past the day being reconciled.**
  This fixes one caller, not the rule. Any other backfill could still cause
  the bug.

## Consequences
- A backfill ahead of the watermark loads its rows but leaves the bookmark.
  The next scheduled run then reads from the old watermark up to now,
  including the backfilled range again, harmlessly, because the load is
  idempotent.
- Repairing the gap left by the bug was an ordinary backfill
  (`python -m pipeline run --backfill --start 2026-12-21T09:45:00Z
  --end 2026-12-22T00:00:00Z`). It inserted 866 rows and left the watermark
  alone (RUNBOOK.md, "A gap in loaded data").
- Tests: `test_watermark_never_jumps_over_a_gap` (state level) and
  `test_backfill_step_does_not_jump_the_watermark_over_a_gap` (through the
  Airflow task bodies). With rule 2 removed, the first one fails.

## How I would explain this in an interview
"My watermark promises 'everything before this time is loaded'. `GREATEST`
protected it from moving backwards, but in the first Airflow run a backfill of
a later day pushed it forwards over a 14-hour hole, which would have lost 866
events silently. Now it only moves if the loaded window starts at or before
it, so it can never skip unloaded time. I found it because I verified against
real state, not just tests, and I added a test that fails without the fix."
