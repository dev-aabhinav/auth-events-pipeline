"""Copy fact_auth_events to BigQuery, one day partition at a time (ADR 0026).

Plain English: the warden keeps a photocopy of each day's register book in a
second building. Every 15 minutes we check which books changed since their
last photocopy and photocopy those books again, whole. A photocopy always
replaces the old one, so doing it twice never makes two copies.

How:
1. `changed_days`: compare each recent day's fingerprint in PostgreSQL with the
   fingerprint stored in `bigquery_sync_state` when it was last copied.
2. `export_day`: read the day's rows and its fingerprint in ONE snapshot.
3. `load_day`: a BigQuery load job writes them to `table$YYYYMMDD` with
   WRITE_TRUNCATE, which replaces exactly that partition, atomically.
4. `record_sync`: store the fingerprint that was copied.

No DML anywhere: the free BigQuery sandbox does not allow INSERT, UPDATE,
DELETE or MERGE, while load jobs are allowed and are not billed as queries.
If step 3 fails, step 4 never runs, so the day still looks changed and the
next sync copies it again. If step 4 fails after step 3, the next sync copies
the same rows again: harmless, because WRITE_TRUNCATE replaces.
"""

from __future__ import annotations

import io
import json
import logging
import re
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import psycopg
from google.cloud import bigquery
from psycopg.rows import dict_row

from pipeline.config import Settings
from pipeline.db import SQL_DIR
from pipeline.transform import FACT_COLUMNS

log = logging.getLogger(__name__)

TABLE_NAME = "fact_auth_events"
# Only one sync at a time: two syncs could otherwise finish in the "wrong"
# order and record a newer fingerprint for an older copy. 7_201_001/002 are
# the migration and partition locks.
SYNC_LOCK_ID = 7_201_003
LOAD_TIMEOUT_SECONDS = 300
DAILY_COUNTS_SQL = SQL_DIR / "bigquery" / "daily_counts.sql"

# Every column of the PostgreSQL fact table, in the same order. `details` is
# jsonb in PostgreSQL and a STRING holding JSON text here: JSON_VALUE() reads
# it the same way, and a string has no loading surprises (ADR 0026).
EXPORT_COLUMNS: tuple[str, ...] = (*FACT_COLUMNS, "loaded_at", "updated_at")
_REQUIRED = {"event_key", "stream", "event_time", "event_date", "realm", "realm_id",
             "event_type", "category", "details", "run_id", "loaded_at", "updated_at"}  # fmt: skip
_TYPES = {"event_date": "DATE", "event_time": "TIMESTAMP", "loaded_at": "TIMESTAMP",
          "updated_at": "TIMESTAMP"}  # fmt: skip
SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField(
        name, _TYPES.get(name, "STRING"), mode="REQUIRED" if name in _REQUIRED else "NULLABLE"
    )
    for name in EXPORT_COLUMNS
]
PARTITION_FIELD = "event_date"
CLUSTER_FIELDS = ["realm", "event_type"]

# Google's naming rules, checked before a name is put into SQL text.
_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_DATASET_RE = re.compile(r"^[A-Za-z0-9_]{1,1024}$")

# Fingerprint of one day: every key with the time it last really changed.
# updated_at moves only when a row's content changes (ADR 0022), and rows are
# never deleted, so the fingerprint changes exactly when the day's content
# does. Epoch microseconds rather than updated_at::text, which would depend on
# the session's TimeZone setting.
_FINGERPRINT = """md5(string_agg(
        event_key || '|' || (extract(epoch FROM updated_at) * 1000000)::bigint,
        ',' ORDER BY event_key))"""


class BigQueryLike(Protocol):
    """The four google.cloud.bigquery.Client methods the sync uses (tests use a fake)."""

    def create_dataset(self, dataset: bigquery.Dataset, exists_ok: bool = ...) -> Any: ...

    def create_table(self, table: bigquery.Table, exists_ok: bool = ...) -> Any: ...

    def load_table_from_file(
        self, file_obj: Any, destination: str, *, job_config: bigquery.LoadJobConfig
    ) -> Any: ...

    def query(self, query: str, *, job_config: bigquery.QueryJobConfig) -> Any: ...


@dataclass(frozen=True)
class DayCopy:
    """One day as read from PostgreSQL in a single snapshot."""

    day: date
    rows: list[dict[str, Any]]
    fingerprint: str


@dataclass
class SyncResult:
    target_table: str
    days: list[dict[str, Any]] = field(default_factory=list)  # day, rows, job_id
    seconds: float = 0.0

    def summary(self) -> dict[str, Any]:
        """Small JSON-able summary (Airflow XCom, CLI output)."""
        return {
            "target_table": self.target_table,
            "days_copied": len(self.days),
            "rows_copied": sum(d["rows"] for d in self.days),
            "days": self.days,
            "seconds": round(self.seconds, 3),
        }


def target_table(settings: Settings) -> str:
    """`project.dataset.fact_auth_events`, after checking both names."""
    if not _PROJECT_RE.fullmatch(settings.bigquery_project):
        raise ValueError(f"invalid BIGQUERY_PROJECT {settings.bigquery_project!r}")
    if not _DATASET_RE.fullmatch(settings.bigquery_dataset):
        raise ValueError(f"invalid BIGQUERY_DATASET {settings.bigquery_dataset!r}")
    return f"{settings.bigquery_project}.{settings.bigquery_dataset}.{TABLE_NAME}"


def client_from_settings(settings: Settings) -> bigquery.Client:
    """A BigQuery client authenticated with the service-account key file.

    The key path comes from settings explicitly, rather than whatever Google's
    default credential lookup would find on the machine.
    """
    from google.oauth2 import service_account

    credentials = service_account.Credentials.from_service_account_file(  # type: ignore[no-untyped-call]
        settings.google_application_credentials,
        scopes=["https://www.googleapis.com/auth/bigquery"],
    )
    return bigquery.Client(
        project=settings.bigquery_project,
        credentials=credentials,
        location=settings.bigquery_location,
    )


def ensure_table(client: BigQueryLike, settings: Settings) -> str:
    """Create the dataset and the partitioned, clustered table if missing."""
    table_id = target_table(settings)
    dataset = bigquery.Dataset(f"{settings.bigquery_project}.{settings.bigquery_dataset}")
    dataset.location = settings.bigquery_location
    client.create_dataset(dataset, exists_ok=True)
    table = bigquery.Table(table_id, schema=SCHEMA)
    # One partition per event day, like PostgreSQL: a query for one day reads
    # (and bills) one day. Clustering sorts each partition by realm and event
    # type, so filters on them read fewer blocks.
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY, field=PARTITION_FIELD
    )
    table.clustering_fields = CLUSTER_FIELDS
    # A query without a date filter is rejected instead of scanning everything.
    table.require_partition_filter = True
    client.create_table(table, exists_ok=True)
    return table_id


def changed_days(conn: psycopg.Connection[Any], table_id: str, since: date) -> list[date]:
    """Days from `since` on whose rows differ from what was last copied to `table_id`."""
    rows = conn.execute(
        f"""WITH f AS (
                SELECT event_date, {_FINGERPRINT} AS fingerprint
                  FROM fact_auth_events
                 WHERE event_date >= %(since)s
                 GROUP BY event_date)
            SELECT f.event_date
              FROM f
              LEFT JOIN bigquery_sync_state s
                     ON s.target_table = %(table)s AND s.event_date = f.event_date
             WHERE s.fingerprint IS DISTINCT FROM f.fingerprint
             ORDER BY f.event_date""",
        {"since": since, "table": table_id},
    ).fetchall()
    return [r[0] for r in rows]


def export_day(conn: psycopg.Connection[Any], day: date) -> DayCopy:
    """The day's rows and fingerprint, both from the same snapshot.

    REPEATABLE READ: both queries see the database as of the first one, so a
    load committing in between can't make the fingerprint describe rows we
    didn't copy. (If it does commit in between, the next sync sees a new
    fingerprint and copies the day again.)
    """
    columns = ", ".join(EXPORT_COLUMNS)
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        fp_row = conn.execute(
            f"SELECT {_FINGERPRINT} FROM fact_auth_events WHERE event_date = %s", (day,)
        ).fetchone()
        with conn.cursor(row_factory=dict_row) as cur:
            rows = cur.execute(
                f"SELECT {columns} FROM fact_auth_events WHERE event_date = %s ORDER BY event_key",
                (day,),
            ).fetchall()
    fingerprint = fp_row[0] if fp_row and fp_row[0] else ""
    return DayCopy(day=day, rows=rows, fingerprint=fingerprint)


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        # UTC, no zone suffix: BigQuery reads a TIMESTAMP without a zone as UTC.
        return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        # jsonb → JSON text, keys sorted so the same content is the same text.
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return value


def to_ndjson(rows: Iterable[dict[str, Any]]) -> bytes:
    """Newline-delimited JSON: one object per row, in EXPORT_COLUMNS order."""
    lines = (
        json.dumps({c: _json_value(row[c]) for c in EXPORT_COLUMNS}, ensure_ascii=False)
        for row in rows
    )
    return "".join(line + "\n" for line in lines).encode("utf-8")


def load_job_config() -> bigquery.LoadJobConfig:
    return bigquery.LoadJobConfig(
        schema=SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        # Replace the destination (here: one partition), all or nothing.
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        # Any row BigQuery can't parse fails the whole job; nothing is skipped.
        max_bad_records=0,
    )


def load_day(client: BigQueryLike, table_id: str, copy: DayCopy) -> str:
    """Replace the day's partition with `copy.rows`; return the load job id."""
    destination = f"{table_id}${copy.day:%Y%m%d}"  # partition decorator
    job = client.load_table_from_file(
        io.BytesIO(to_ndjson(copy.rows)), destination, job_config=load_job_config()
    )
    job.result(timeout=LOAD_TIMEOUT_SECONDS)  # waits; raises if the job failed
    if job.output_rows != len(copy.rows):
        raise RuntimeError(
            f"BigQuery load of {copy.day} wrote {job.output_rows} rows, expected {len(copy.rows)}"
        )
    return str(job.job_id)


def record_sync(conn: psycopg.Connection[Any], table_id: str, copy: DayCopy, job_id: str) -> None:
    conn.execute(
        """INSERT INTO bigquery_sync_state
               (target_table, event_date, fingerprint, row_count, job_id)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (target_table, event_date) DO UPDATE
              SET fingerprint = EXCLUDED.fingerprint, row_count = EXCLUDED.row_count,
                  job_id = EXCLUDED.job_id, synced_at = now()""",
        (table_id, copy.day, copy.fingerprint, len(copy.rows), job_id),
    )


def sync_bigquery(
    settings: Settings,
    conn: psycopg.Connection[Any],
    client: BigQueryLike,
    *,
    today: date,
    days: Sequence[date] | None = None,
) -> SyncResult:
    """Copy changed days (or exactly `days`, if given) to BigQuery.

    `days=None`: every day since `today - lookback` whose fingerprint changed.
    `days=[...]`: those days, changed or not (re-copy on request). A day with
    no rows in PostgreSQL is skipped: there is nothing to write, and loading
    an empty file is not needed to keep anything correct, as rows are never
    deleted from fact_auth_events.
    """
    started = time.monotonic()
    table_id = ensure_table(client, settings)
    result = SyncResult(target_table=table_id)
    conn.execute("SELECT pg_advisory_lock(%s)", (SYNC_LOCK_ID,))
    try:
        if days is None:
            since = today - timedelta(days=settings.bigquery_sync_lookback_days)
            todo = changed_days(conn, table_id, since)
        else:
            todo = sorted(set(days))
        for day in todo:
            copy = export_day(conn, day)
            if not copy.rows:
                log.info("BigQuery sync: %s has no rows in PostgreSQL, skipped", day)
                continue
            job_id = load_day(client, table_id, copy)
            record_sync(conn, table_id, copy, job_id)
            result.days.append({"day": day.isoformat(), "rows": len(copy.rows), "job_id": job_id})
            log.info("BigQuery sync: %s → %d rows (job %s)", day, len(copy.rows), job_id)
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SYNC_LOCK_ID,))
    result.seconds = time.monotonic() - started
    return result


def daily_counts_sql(table_id: str, path: Path = DAILY_COUNTS_SQL) -> str:
    return path.read_text().replace("{table}", table_id)


def compare_daily_counts(
    settings: Settings,
    conn: psycopg.Connection[Any],
    client: BigQueryLike,
    start: date,
    end: date,
) -> list[dict[str, Any]]:
    """Rows per day in PostgreSQL vs BigQuery, `start`..`end` inclusive.

    The BigQuery query is capped by `maximum_bytes_billed`: if it would bill
    more, BigQuery refuses to run it rather than charge for it.
    """
    table_id = target_table(settings)
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("start_date", "DATE", start),
            bigquery.ScalarQueryParameter("end_date", "DATE", end),
        ],
        maximum_bytes_billed=settings.bigquery_max_bytes_billed,
    )
    bq = {r["event_date"]: r["row_count"] for r in
          client.query(daily_counts_sql(table_id), job_config=job_config).result()}  # fmt: skip
    pg = dict(
        conn.execute(
            """SELECT event_date, count(*) FROM fact_auth_events
                WHERE event_date BETWEEN %s AND %s GROUP BY event_date""",
            (start, end),
        ).fetchall()
    )
    return [
        {
            "day": d.isoformat(),
            "postgres": pg.get(d, 0),
            "bigquery": bq.get(d, 0),
            "match": pg.get(d, 0) == bq.get(d, 0),
        }  # fmt: skip
        for d in sorted(set(pg) | set(bq))
    ]
