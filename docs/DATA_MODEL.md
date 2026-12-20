# Data model

Every table that exists in the warehouse, column by column. Tables are created
by the numbered migrations in `sql/` (`python -m pipeline migrate`). This file
grows with each milestone; the planned tables are sketched in
`ARCHITECTURE.md` section 6. All data is synthetic.

## `schema_migrations` (created by the migration runner)
| Column | Type | Meaning |
|---|---|---|
| `version` | text, PK | File name of an applied migration, e.g. `001_state_and_raw_landing.sql` |
| `applied_at` | timestamptz | When it was applied |

## `pipeline_state` (migration 001)
The watermark per stream: the end of the last window whose events were fully
loaded (ADR 0018). Moved only by the load step (M4), only forward.

| Column | Type | Meaning |
|---|---|---|
| `stream` | text, PK | `user` or `admin` (CHECK) |
| `watermark` | timestamptz, not null | End (exclusive) of the last fully loaded window, UTC |
| `updated_at` | timestamptz | Last change |
| `updated_by_run` | text | Run id that last moved it |

## `raw_events` (migration 001)
One row per Keycloak API response, stored unchanged (ADR 0019).

| Column | Type | Meaning |
|---|---|---|
| `raw_id` | bigint identity, PK | Surrogate key |
| `run_id` | text | Pipeline run that fetched it (Airflow run id, or `manual__...`) |
| `stream` | text | `user` (`/events`) or `admin` (`/admin-events`) |
| `window_start`, `window_end` | timestamptz | The run's extract window `[start, end)` (CHECK end > start) |
| `page_kind` | text | `page` (normal page) or `tie` (all events in one millisecond) |
| `page_number` | integer ≥ 0 | Order of the response within the run and stream |
| `request_params` | jsonb | Exact query parameters sent (`dateFrom`, `dateTo`, `direction`, `first`, `max`) |
| `event_count` | integer ≥ 0 | Events in the response |
| `payload` | jsonb | The response body: a JSON array of Keycloak event objects |
| `fetched_at` | timestamptz | When the response was received |
| `landed_at` | timestamptz | When the row was inserted |

Keys and indexes: `UNIQUE (run_id, stream, page_number)` (a retry replaces a
run's pages instead of duplicating them); index `(run_id, stream)` for replay;
index `(fetched_at)` for retention.

Contains raw IP addresses and usernames from Keycloak (synthetic here). Retention
is decided in the M3 privacy ADR.

## Event keys
`<stream>:<keycloak id>`, or `<stream>:sha256:<hex>` if an event has no id
(ADR 0017). Used to de-duplicate pages within a run and, from M4, as the
conflict key of the fact table.
