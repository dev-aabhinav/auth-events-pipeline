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
| `updated_by_run` | text | Run id that last moved it (a load that keeps the value does not change it, ADR 0025) |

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

Contains raw IP addresses and usernames from Keycloak (synthetic here).
Retention: 30 days, deleted daily by the `auth_events_maintenance` DAG (ADR 0020).

## `quarantine_events` (migration 002)
Events that failed validation, exactly as received, with every failed rule
(ADR 0006, ADR 0021; rules in `DATA_QUALITY.md`).

| Column | Type | Meaning |
|---|---|---|
| `quarantine_id` | bigint identity, PK | Surrogate key |
| `run_id` | text | Run whose transform quarantined it |
| `stream` | text | `user` or `admin` (CHECK) |
| `event_key` | text | Event key (ADR 0017) |
| `rule_ids` | text[], not empty (CHECK) | Every rule the event failed, e.g. `{invalid_ip}` |
| `event` | jsonb | The event as received (raw IPs included) |
| `event_time` | timestamptz, nullable | Parsed event time; NULL when the time itself was invalid |
| `quarantined_at` | timestamptz | When it was written |

Keys and indexes: `UNIQUE (run_id, stream, event_key)` (a rerun replaces the
run's rows); index `(quarantined_at)` for triage and retention; GIN index on
`rule_ids` for "all rows that failed rule X". Retention: 30 days, like raw.

## `fact_auth_events` (migration 003)
One row per valid event, both streams in one shape. The transform produces
these columns (`pipeline/transform.py`, `FACT_COLUMNS`); the load upserts them
(ADR 0022). Range-partitioned by `event_date`, one partition per UTC day named
`fact_auth_events_pYYYYMMDD`, created by the load before inserting
(`pipeline/partitions.py`), plus `fact_auth_events_default` as a safety net
that should stay empty.

Keys and checks: `PRIMARY KEY (event_date, event_key)` (the partition column
must be part of it); `CHECK (event_date = UTC date of event_time)`; CHECKs on
`stream` and `category`. Indexes (created on every partition): `event_time`;
`(event_date, category, event_type)`; `(ip_hash, event_time)`;
`(user_id, event_time)`.

| Column | Type (pandas) | Meaning |
|---|---|---|
| `event_key` | string | `user:<id>` / `admin:<id>` (ADR 0017); the load's conflict key |
| `stream` | string | `user` or `admin` |
| `event_id` | string | Keycloak's event UUID |
| `event_time` | datetime, UTC | Event time (Keycloak `time`, epoch ms) |
| `event_date` | date | UTC calendar day of `event_time`: the partition key |
| `realm` | string | Realm name the pipeline reads (`KEYCLOAK_REALM`) |
| `realm_id` | string | Keycloak's realm UUID from the event |
| `event_type` | string | User: Keycloak `type` (`LOGIN`, `LOGIN_ERROR`, ...). Admin: `ADMIN_<operation>_<resource>`, e.g. `ADMIN_UPDATE_USER` |
| `category` | string | `success`, `failure`, `token`, `logout`, `admin_action` (or `other`) |
| `client_id` | string | User events: the client's `clientId`. Admin events: the internal id of the client the actor used |
| `user_id` | string, nullable | User events: the user. Admin events: the **actor**. NULL for `user_not_found` |
| `username` | string, nullable | From the current Keycloak user lookup by `user_id`; NULL for deleted users and service accounts |
| `username_attempt_hash` | string, nullable | Keyed hash of the typed username, only when no user matched (ADR 0020) |
| `session_id` | string, nullable | Keycloak session; NULL for errors, service-account logins and admin events |
| `ip_hash` | string | HMAC-SHA256 of the canonical IP, 32 hex chars (ADR 0020) |
| `error` | string, nullable | Keycloak error code, e.g. `invalid_user_credentials` |
| `details` | JSON object | User: `auth_method`, `grant_type`, `client_auth_method`, `scope`. Admin: `operation`, `resource_type`, `resource_path`, `target_user_id`, `action`, and `enabled` / `roles` when relevant |
| `run_id` | string | Run that inserted the row or last changed its content |

Database-only columns: `loaded_at` (first insert) and `updated_at` (last real
change); an identical re-read changes neither.

Admin `details.action` values: `create_user`, `update_user`, `delete_user`,
`disable_user`, `enable_user`, `grant_realm_roles`, `revoke_realm_roles`,
`grant_client_roles`, `revoke_client_roles`, otherwise
`<operation>_<resource>` in lower case.

## Event keys
`<stream>:<keycloak id>`, or `<stream>:sha256:<hex>` if an event has no id
(ADR 0017). Used to de-duplicate pages within a run and, from M4, as the
conflict key of the fact table.

## `pipeline_runs` (migration 003)
One row per run id; an Airflow retry of the same run updates it
(`pipeline/runs.py`). Written outside the load's transaction, so a failed
run's status and error survive the rollback.

| Column | Type | Meaning |
|---|---|---|
| `run_id` | text, PK | Airflow run id or `manual__...` |
| `status` | text | `running`, `success` or `failed` (CHECK) |
| `backfill` | boolean | Run ignored the watermark |
| `interval_start`, `interval_end` | timestamptz | The interval the run owns |
| `attempt` | integer ≥ 1 | 1, then +1 for every retry of the same run id |
| `started_at`, `finished_at` | timestamptz | Latest attempt |
| `events_extracted` | integer | Unique events read from Keycloak |
| `rows_inserted` / `rows_updated` / `rows_unchanged` | integer | Upsert outcome (ADR 0022); "unchanged" = overlap re-reads |
| `rows_quarantined` | integer | Events that failed validation |
| `watermarks` | jsonb | Per stream, after the run |
| `step_seconds` | jsonb | `{"extract": .., "transform": .., "load": ..}` (single-run timings, not benchmarks) |
| `error` | text | `ExceptionType: message` of a failed attempt |

## `bigquery_sync_state` (migration 004, M6)
What has been copied to BigQuery, per target table and day (ADR 0026). Written
by `pipeline/bigquery_sync.py` only after a load job succeeded.

| Column | Type | Meaning |
|---|---|---|
| `target_table` | text, PK part | `project.dataset.fact_auth_events`; a new target starts from zero |
| `event_date` | date, PK part | The day, which is the BigQuery partition |
| `fingerprint` | text | md5 over the day's `(event_key, updated_at)` in key order, as copied |
| `row_count` | integer ≥ 0 | Rows copied |
| `job_id` | text | BigQuery load job that wrote the partition |
| `synced_at` | timestamptz | When the copy was recorded |

A day is copied again when the fingerprint of its rows in `fact_auth_events`
differs from the one stored here.

## BigQuery: `fact_auth_events` (optional copy, M6)
Created by `ensure_table` in `pipeline/bigquery_sync.py`, not by a migration.

- **Columns:** the same names as the PostgreSQL table, in `FACT_COLUMNS`
  order, then `loaded_at` and `updated_at`.
  - Types: `date` → DATE, `timestamptz` → TIMESTAMP (UTC), `text` → STRING.
  - `jsonb` → STRING holding JSON text with sorted keys (`details`); read it
    with `JSON_VALUE(details, '$.key')`.
  - Nullability matches PostgreSQL (NOT NULL → REQUIRED). A test compares
    this against PostgreSQL's catalogue.
- **Partitioned** by `event_date` (DAY), **clustered** by `realm, event_type`.
  Every query must filter on `event_date` (`require_partition_filter`).
- **Written** one whole partition at a time (`WRITE_TRUNCATE` load job). There
  is no primary key in BigQuery; a day is never appended to, so a key appears
  once.
- **Sandbox:** tables expire 60 days after creation, and partitions 60 days
  after their date.

## Summary tables (migration 005, M7)
Rebuilt by `pipeline/summaries.py` (SQL in `sql/summaries/`): for the last 3
days, `DELETE` the days and `INSERT ... SELECT` them again from
`fact_auth_events`, all four tables in one transaction (ADR 0027). Every table
has `computed_at` (when the row was written).

### `summary_logins_hourly`
| Column | Meaning |
|---|---|
| `event_date`, `hour_start`, `realm` | PK; `hour_start` is the UTC hour (CHECK: same day as `event_date`) |
| `logins`, `login_failures` | `LOGIN`, `LOGIN_ERROR` events (people) |
| `client_logins` | `CLIENT_LOGIN` (service accounts, e.g. the pipeline itself) |
| `token_events`, `logouts`, `admin_actions` | By category |
| `users_logged_in` | Distinct users with a `LOGIN` that hour |
| `users_failed` | Distinct users (or unknown typed names) with a `LOGIN_ERROR` |

### `summary_user_failures_daily`
| Column | Meaning |
|---|---|
| `event_date`, `realm`, `user_key` | PK; `user_key` = `user_id`, or `unknown:<username_attempt_hash>` for a name that doesn't exist |
| `username` | From the user lookup (fake names) |
| `logins`, `failures`, `failure_rate` | `failure_rate` = failures / (logins + failures), 4 decimals, CHECK 0..1 |
| `invalid_credentials`, `user_disabled`, `user_not_found` | Failures by Keycloak error |
| `distinct_ips` | Distinct hashed IPs used |

### `summary_admin_actions_daily`
| Column | Meaning |
|---|---|
| `event_date`, `realm`, `actor_user_id`, `action` | PK; `action` from the transform (`create_user`, `disable_user`, `grant_realm_roles`, ...) |
| `actor_username` | The staff member (fake) |
| `actions`, `target_users` | Count, and distinct users changed |

### `suspicious_activity`
| Column | Meaning |
|---|---|
| `event_date`, `rule`, `realm`, `subject` | PK. `rule`: `brute_force_user` or `password_spray_ip` (CHECK) |
| `subject_type`, `subject` | `user` + `user_key`, or `ip` + `ip_hash` |
| `username` | For `user` findings |
| `first_seen`, `last_seen` | The subject's first and last login failure that day |
| `failures` | All of the subject's login failures that day |
| `peak` | The number that crossed the threshold: failures within 10 minutes (brute force), or accounts within 1 hour (spray) |
| `distinct_users`, `distinct_ips` | Accounts tried; IPs used |
| `succeeded_after` | Brute force followed by a successful login within 10 minutes |

## Role `dashboard_reader` (migration 005)
Read-only login for Grafana. SELECT on `fact_auth_events`, `pipeline_runs`,
`pipeline_state`, `bigquery_sync_state`, the four summary tables, and the
columns of `quarantine_events` except `event`. No access to `raw_events`. The
password is set by `python -m pipeline migrate` from `DASHBOARD_DB_PASSWORD`.
