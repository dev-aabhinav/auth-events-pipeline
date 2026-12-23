"""Run tracking: one row per run in pipeline_runs (status, counts, timings, error).

Each function commits on its own (a one-statement transaction on an autocommit
connection), deliberately outside the load's transaction: when a load fails and
rolls back, the "failed" status and the error message must still be saved.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb


def start_run(
    conn: psycopg.Connection[Any],
    run_id: str,
    interval_start: datetime | None,
    interval_end: datetime | None,
    *,
    backfill: bool = False,
) -> int:
    """Mark a run as running. A retry of the same run id increments `attempt`. Returns it."""
    row = conn.execute(
        """INSERT INTO pipeline_runs AS r (run_id, status, backfill, interval_start, interval_end)
           VALUES (%s, 'running', %s, %s, %s)
           ON CONFLICT (run_id) DO UPDATE
               SET status = 'running', attempt = r.attempt + 1, started_at = now(),
                   finished_at = NULL, error = NULL,
                   backfill = EXCLUDED.backfill,
                   interval_start = COALESCE(EXCLUDED.interval_start, r.interval_start),
                   interval_end = COALESCE(EXCLUDED.interval_end, r.interval_end)
           RETURNING attempt""",
        (run_id, backfill, interval_start, interval_end),
    ).fetchone()
    assert row is not None
    attempt: int = row[0]
    return attempt


def finish_run(conn: psycopg.Connection[Any], run_id: str, metrics: dict[str, Any]) -> None:
    """Mark a run successful and store its metrics (columns of pipeline_runs)."""
    conn.execute(
        """UPDATE pipeline_runs
              SET status = 'success', finished_at = now(),
                  events_extracted = %(events_extracted)s,
                  rows_inserted = %(rows_inserted)s, rows_updated = %(rows_updated)s,
                  rows_unchanged = %(rows_unchanged)s, rows_quarantined = %(rows_quarantined)s,
                  watermarks = %(watermarks)s, step_seconds = %(step_seconds)s
            WHERE run_id = %(run_id)s""",
        {
            "events_extracted": metrics.get("events_extracted"),
            "rows_inserted": metrics.get("rows_inserted"),
            "rows_updated": metrics.get("rows_updated"),
            "rows_unchanged": metrics.get("rows_unchanged"),
            "rows_quarantined": metrics.get("rows_quarantined"),
            "watermarks": Jsonb(metrics.get("watermarks", {})),
            "step_seconds": Jsonb(metrics.get("step_seconds", {})),
            "run_id": run_id,
        },
    )


def fail_run(conn: psycopg.Connection[Any], run_id: str, error: BaseException) -> None:
    """Mark a run failed with a one-line error (type and message, no traceback)."""
    message = f"{type(error).__name__}: {error}"[:2000]
    conn.execute(
        """UPDATE pipeline_runs SET status = 'failed', finished_at = now(), error = %s
            WHERE run_id = %s""",
        (message, run_id),
    )


def resume_run(conn: psycopg.Connection[Any], run_id: str) -> None:
    """Mark an existing run as running again, without counting a new attempt.

    Used by the Airflow `load` task: the run row was created by `extract`
    (start_run). If `load` failed and Airflow retries it, the row must go back
    from "failed" to "running", but extraction did not start again, so
    `attempt` stays. A run id with no row is an error: load never runs alone.
    """
    cur = conn.execute(
        """UPDATE pipeline_runs SET status = 'running', finished_at = NULL, error = NULL
            WHERE run_id = %s""",
        (run_id,),
    )
    if cur.rowcount != 1:
        raise LookupError(f"no pipeline_runs row for run {run_id!r}: extract must run first")
