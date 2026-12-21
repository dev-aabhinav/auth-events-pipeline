"""Idempotent load into fact_auth_events, with the watermark moved in the same transaction.

Hostel analogy: copying a page into the master register twice never makes two
entries: before writing a line, the clerk looks it up by its key; if it's
there and identical, nothing is written; if the neat copy has improved, the
line is corrected. The bookmark is moved in the same motion as the copying:
either both happen or neither does.

Steps, all in ONE transaction (`commit_load`):

1. create the day partitions the batch needs;
2. COPY the rows into a temporary staging table (fast bulk insert);
3. upsert from staging into the fact table (ADR 0022):
   - new key → INSERT;
   - existing key, content changed → UPDATE;
   - existing key, content identical → nothing (no write, no dead row);
4. move each stream's watermark forward to the end of its window.

If the process dies anywhere before COMMIT, PostgreSQL discards everything:
no rows, no watermark move. The next run re-reads the same window and does
the whole thing again. `fault` lets tests crash at each step on purpose.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import pandas as pd
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from pipeline.partitions import ensure_partitions
from pipeline.state import advance_watermark
from pipeline.streams import Stream
from pipeline.transform import FACT_COLUMNS
from pipeline.window import ExtractWindow

# Columns that describe the event. A re-read row whose content columns are all
# unchanged is "unchanged", whatever run read it: run_id, loaded_at and
# updated_at are bookkeeping and deliberately left out of the comparison.
KEY_COLUMNS = ("event_date", "event_key")
CONTENT_COLUMNS = tuple(c for c in FACT_COLUMNS if c not in KEY_COLUMNS and c != "run_id")

# Points where tests may inject a crash (see tests/integration/test_load.py).
CHECKPOINTS = ("partitions_created", "staged", "upserted", "watermark_moved")

Fault = Callable[[str], None]


def _no_fault(_: str) -> None:
    return None


@dataclass(frozen=True)
class LoadCounts:
    staged: int
    inserted: int
    updated: int
    unchanged: int


def _value(value: Any) -> Any:
    """pandas value → something psycopg can send."""
    if isinstance(value, dict):
        return Jsonb(value)
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float) and pd.isna(value):
        return None
    return value


def rows_for_copy(frame: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Fact rows as plain tuples in FACT_COLUMNS order, NA → None, dict → Jsonb."""
    ordered = frame[list(FACT_COLUMNS)]
    return [tuple(_value(v) for v in row) for row in ordered.itertuples(index=False, name=None)]


def _upsert_statement() -> sql.Composed:
    """INSERT ... ON CONFLICT DO UPDATE ... WHERE content IS DISTINCT FROM.

    `username` uses COALESCE: if a user was deleted between two reads of the
    same event, the re-read has no username; keep the one we had instead of
    erasing it.
    """
    cols = sql.SQL(", ").join(map(sql.Identifier, FACT_COLUMNS))

    def new(c: str) -> sql.Composable:
        if c == "username":
            return sql.SQL("COALESCE(EXCLUDED.username, f.username)")
        return sql.SQL("EXCLUDED.{}").format(sql.Identifier(c))

    assignments = sql.SQL(", ").join(
        [sql.SQL("{} = {}").format(sql.Identifier(c), new(c)) for c in CONTENT_COLUMNS]
        + [sql.SQL("run_id = EXCLUDED.run_id, updated_at = now()")]
    )
    old_content = sql.SQL(", ").join(
        sql.SQL("f.{}").format(sql.Identifier(c)) for c in CONTENT_COLUMNS
    )
    new_content = sql.SQL(", ").join(new(c) for c in CONTENT_COLUMNS)
    return sql.SQL(
        """INSERT INTO fact_auth_events AS f ({cols})
           SELECT {cols} FROM stage_fact_auth_events
           ON CONFLICT (event_date, event_key) DO UPDATE SET {assignments}
           WHERE ({old}) IS DISTINCT FROM ({new})
           RETURNING 1"""
    ).format(cols=cols, assignments=assignments, old=old_content, new=new_content)


def load_rows(
    conn: psycopg.Connection[Any], frame: pd.DataFrame, fault: Fault = _no_fault
) -> LoadCounts:
    """Stage and upsert fact rows. Must run inside the caller's transaction."""
    days = set(frame["event_date"]) if len(frame) else set()
    ensure_partitions(conn, days)
    fault("partitions_created")
    # ON COMMIT DROP: the staging table disappears with the transaction, so a
    # crashed run leaves nothing behind, and concurrent runs (separate
    # sessions) each have their own private staging table.
    conn.execute(
        """CREATE TEMP TABLE stage_fact_auth_events
               (LIKE fact_auth_events INCLUDING DEFAULTS) ON COMMIT DROP"""
    )
    rows = rows_for_copy(frame)
    copy_sql = sql.SQL("COPY stage_fact_auth_events ({}) FROM STDIN").format(
        sql.SQL(", ").join(map(sql.Identifier, FACT_COLUMNS))
    )
    with conn.cursor() as cur:
        with cur.copy(copy_sql) as copy:
            for row in rows:
                copy.write_row(row)
        fault("staged")
        # Counting: keys that already exist before the upsert can only be
        # updated or unchanged; the rest are inserts. RETURNING gives one row
        # per row actually written (inserted or updated); rows skipped by the
        # WHERE (identical content) return nothing. Exact, and inside the same
        # transaction, so no other load can change the answer in between.
        # (The well-known `RETURNING xmax = 0` trick is not allowed on a
        # partitioned table: PostgreSQL rejects system columns there.)
        cur.execute(
            """SELECT count(*) FROM stage_fact_auth_events s
                 JOIN fact_auth_events f USING (event_date, event_key)"""
        )
        existing_row = cur.fetchone()
        existing = int(existing_row[0]) if existing_row else 0
        cur.execute(_upsert_statement())
        written = len(cur.fetchall())
    fault("upserted")
    inserted = len(rows) - existing
    return LoadCounts(
        staged=len(rows),
        inserted=inserted,
        updated=written - inserted,
        unchanged=existing - (written - inserted),
    )


def commit_load(
    conn: psycopg.Connection[Any],
    run_id: str,
    frame: pd.DataFrame,
    windows: Mapping[Stream, ExtractWindow],
    fault: Fault = _no_fault,
) -> tuple[LoadCounts, dict[str, str]]:
    """Load the rows and move every stream's watermark in ONE transaction; commit.

    Returns the counts and the watermarks after the load (ISO strings). A
    backfill passes its own (old) window ends; GREATEST in advance_watermark
    keeps the newer watermark, so a backfill never moves it backwards.
    """
    with conn.transaction():
        counts = load_rows(conn, frame, fault)
        watermarks: dict[str, str] = {
            stream: advance_watermark(conn, stream, window.end, run_id).isoformat()
            for stream, window in sorted(windows.items())
        }
        fault("watermark_moved")
    return counts, watermarks
