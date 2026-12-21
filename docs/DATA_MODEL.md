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

Contains raw IP addresses and usernames from Keycloak (synthetic here).
Retention: 30 days, deleted daily from M5 (ADR 0020).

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

## Transform output (M3; becomes `fact_auth_events` in M4)
One row per valid event, both streams in one shape (`pipeline/transform.py`,
`FACT_COLUMNS`). The table, its partitioning and keys are created in M4.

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
| `run_id` | string | Run that produced the row |

Admin `details.action` values: `create_user`, `update_user`, `delete_user`,
`disable_user`, `enable_user`, `grant_realm_roles`, `revoke_realm_roles`,
`grant_client_roles`, `revoke_client_roles`, otherwise
`<operation>_<resource>` in lower case.

## Event keys
`<stream>:<keycloak id>`, or `<stream>:sha256:<hex>` if an event has no id
(ADR 0017). Used to de-duplicate pages within a run and, from M4, as the
conflict key of the fact table.
