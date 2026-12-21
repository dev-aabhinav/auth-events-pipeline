"""Daily partitions of fact_auth_events ("one register book per day").

The load calls `ensure_partitions` for the days in its batch, inside its own
transaction and before inserting, so rows always land in their day's
partition, never in the default one.

Why partition by day at all (ADR 0007): queries for "today" or "the last 3
days" read only those partitions (partition pruning), and old days can be
dropped or archived as whole tables instead of with a slow DELETE.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta
from typing import Any

import psycopg
from psycopg import sql

PARENT = "fact_auth_events"
# Same idea as the migration lock: one fixed number for "partition creation".
PARTITION_LOCK_ID = 7_201_002


def partition_name(day: date) -> str:
    """fact_auth_events_p20261221: sortable, one per UTC day."""
    return f"{PARENT}_p{day:%Y%m%d}"


def ensure_partitions(conn: psycopg.Connection[Any], days: Iterable[date]) -> list[str]:
    """Create the missing daily partitions for `days`; return the names created.

    Must run inside the caller's transaction. Two loads creating the same day at
    the same moment would race (`CREATE TABLE IF NOT EXISTS` is not safe against
    a concurrent create of the same name), so creation is serialised with a
    transaction-scoped advisory lock; the second load then sees the partition
    and creates nothing.
    """
    wanted = sorted(set(days))
    if not wanted:
        return []
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (PARTITION_LOCK_ID,))
    existing = {
        row[0]
        for row in conn.execute(
            """SELECT c.relname FROM pg_inherits i
                 JOIN pg_class c ON c.oid = i.inhrelid
                 JOIN pg_class p ON p.oid = i.inhparent
                WHERE p.relname = %s""",
            (PARENT,),
        )
    }
    created: list[str] = []
    for day in wanted:
        name = partition_name(day)
        if name in existing:
            continue
        # Identifiers can't be query parameters; psycopg.sql quotes them safely.
        conn.execute(
            sql.SQL("CREATE TABLE {} PARTITION OF {} FOR VALUES FROM ({}) TO ({})").format(
                sql.Identifier(name),
                sql.Identifier(PARENT),
                sql.Literal(day),
                sql.Literal(day + timedelta(days=1)),
            )
        )
        created.append(name)
    return created
