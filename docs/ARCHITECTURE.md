# Architecture

Status: **final (M9)** (source, simulator, extract, transform, load, Airflow scheduling, the BigQuery copy, summaries, suspicious activity and the Grafana dashboard built and verified; the BigQuery side only against a fake client so far). M8 measured the whole path on one machine, and M9 re-measured after the spike fix: see the README's "Measured results", `bench/results/2026-12-23-m8-measurements/` and `bench/results/2026-12-23-m9-spike-crowd/`. Requirements, failure modes and scaling: [SYSTEM_DESIGN.md](SYSTEM_DESIGN.md). Each section is updated in the milestone that
builds it. Anything not yet verified against the running system is marked
*to verify*. All data in this project is synthetic.

## 1. What the system does

Keycloak (the identity server) records every login, failed login, token
refresh, logout and admin change in its own database. Every 15 minutes the
pipeline copies the new events out through Keycloak's Admin REST API, cleans
and validates them, and loads them **idempotently** (running the same window
twice never creates duplicates) into PostgreSQL and, optionally, BigQuery.
An hourly job rebuilds the last 3 days of summary tables and flags
brute-force and password-spray attacks, and a Grafana dashboard shows security
and pipeline health.

## 2. Components

```mermaid
flowchart LR
    subgraph src[Source]
        SIM[Simulator<br/>fake users, scenario modes] -->|real login/token/admin<br/>HTTP endpoints| KC[Keycloak 26.8]
        KC --> KCDB[(Keycloak DB<br/>PostgreSQL 18)]
    end

    subgraph orch[Airflow 3.4 - LocalExecutor]
        D1[DAG 1: auth_events_incremental<br/>every 15 min]
        DM[auth_events_maintenance<br/>daily 00:30: reconcile,<br/>health, retention]
        D2[DAG 2: auth_events_daily_summary<br/>hourly :07, 3-day rebuild]
        AFDB[(Airflow metadata DB<br/>PostgreSQL 18)]
    end

    subgraph wh[Warehouse - PostgreSQL 18]
        RAW[(raw_events)]
        FACT[(fact_auth_events<br/>partitioned by day)]
        Q[(quarantine_events)]
        ST[(pipeline_state<br/>watermark)]
        RUNS[(pipeline_runs)]
        SUM[(daily summaries +<br/>suspicious_activity)]
    end

    BQ[(BigQuery copy<br/>partitioned + clustered<br/>optional, sandbox)]
    SYNC[(bigquery_sync_state<br/>fingerprint per day)]
    GF[Grafana 13<br/>provisioned dashboard,<br/>read-only role]

    KC -->|Admin REST API<br/>service-account token| D1
    D1 --> RAW & FACT & Q & ST & RUNS
    DM --> RAW & FACT & Q
    D1 -.->|sync_bigquery: changed days,<br/>only if a project is set| BQ
    D1 -.-> SYNC
    D2 --> SUM
    FACT --> D2
    FACT & SUM & RUNS & Q --> GF
```

| Component | Role | Hostel-register analogy |
|---|---|---|
| Keycloak | Issues logins and tokens, records events | The security guard writing the logbook |
| Simulator | Generates synthetic traffic through Keycloak's real endpoints | Pretend residents walking through the gate |
| DAG 1 extract | Pages through new events since the watermark minus overlap | The warden's clerk collecting new pages every 15 minutes |
| `pipeline_state` | Watermark per stream (user events, admin events) | The clerk's bookmark: "copied up to 10:45" |
| Overlap window | Re-reads the last 10 minutes each run | Re-reading the last few lines in case the guard wrote late |
| Transform | Flatten, UTC, usernames, tags, IP hashing | Rewriting scribbles neatly in one format and one clock |
| Validate + quarantine | Bad rows set aside with a reason | The "check later" tray |
| Idempotent load | Upsert keyed by event key | Copying a page twice never makes two entries |
| Daily partitions | One partition per event date | One register book per day |
| BigQuery copy | Changed days re-copied whole, one partition each | A photocopy of each changed register book, replacing the old photocopy |
| DAG 2 | Summaries and suspicious activity, 3 days rebuilt every hour | The warden's report, rewritten each hour for the last 3 days so late pages count |
| Suspicious activity | Many failures on one account, or one IP failing on many | The warden's red list: someone trying one door again and again, or one stranger trying every door |
| Grafana (read-only role) | Dashboard over the warehouse | The notice board: anyone can read it, nobody can write in the register through it |

## 3. DAG 1: `auth_events_incremental` (every 15 minutes, built in M5)

```mermaid
flowchart LR
    T["CronDataIntervalTimetable<br/>*/15 * * * * UTC<br/>run at 10:45 owns [10:30, 10:45)"] --> E
    E["extract<br/>start_run, extract both streams,<br/>land raw pages"] -->|"XCom: counts only"| L
    L["load<br/>user lookup, transform, validate,<br/>quarantine, upsert + watermark<br/>(one transaction), finish_run"] --> B
    B["sync_bigquery (M6)<br/>copy changed days;<br/>skipped without a project"]
    E -. final failure .-> A[alert: log line + optional webhook]
    L -. final failure .-> A
    B -. final failure .-> A
```

Each Airflow run owns a **data interval** `[start, end)`. Airflow 3 gives a
cron string a zero-length interval (`CronTriggerTimetable`), so the DAG names
`CronDataIntervalTimetable` explicitly, and `run_interval()` fails a run whose
interval is empty. The extract window is
`[min(watermark, start) - overlap, end)`. The raw API responses are stored
before transforming, so a retry of `load` (or any later replay) reads the same
pages without calling the events API again. Only small summaries (counts,
seconds) travel between tasks through XCom; data goes through the warehouse.

| Setting | Value | Why |
|---|---|---|
| `catchup` | False | The watermark already refills gaps; past ranges use `airflow backfill create` |
| `max_active_runs` | 1 | Watermark moves stay in order |
| retries | 3, exponential backoff 1 → 2 → 4 min (max 10) | Rides out a Keycloak or database restart |
| `execution_timeout` | 10 min | A hung call cannot hold the run |
| `on_failure_callback` | `alert_on_failure` | Fires only after the last retry |
| backfill | run type `backfill`, or param `backfill=true` | Ignores the watermark; never moves it back or across a gap (ADR 0025) |
| manual trigger | owns the last full 15-minute interval before the trigger | Airflow 3 manual runs have no data interval of their own |

Deployment, secrets and the reasons for this split: ADR 0024. Operations:
[RUNBOOK.md](RUNBOOK.md).

### Maintenance DAG: `auth_events_maintenance` (daily, 00:30 UTC, M5)
Three independent tasks, so one failing does not block the others:
`reconcile_previous_day` (re-extract and reload yesterday as a backfill, catching
events later than the overlap), `health_check` (watermarks less than 1 hour
behind, default partition empty; raises and alerts otherwise) and `retention`
(delete `raw_events` and `quarantine_events` older than 30 days, ADR 0020).

### BigQuery copy (built in M6, ADR 0026)
PostgreSQL is the source of truth; BigQuery holds a copy, one partition per
day. The free sandbox allows no DML (so no MERGE), so each changed day is
replaced whole by a load job.

```mermaid
flowchart LR
    F[(fact_auth_events)] -->|"fingerprint per day:<br/>md5(event_key, updated_at)"| CD{differs from<br/>bigquery_sync_state?}
    CD -->|no| SKIP[nothing to do]
    CD -->|yes| EX["export_day<br/>rows + fingerprint,<br/>one REPEATABLE READ snapshot"]
    EX --> NJ[NDJSON] --> LJ["load job → table$YYYYMMDD<br/>WRITE_TRUNCATE (replace partition)"]
    LJ -->|"output_rows = rows sent"| REC[record fingerprint<br/>in bigquery_sync_state]
    LJ -.->|fails| RETRY[state unchanged:<br/>next sync copies the day again]
```

The days checked are the last `BIGQUERY_SYNC_LOOKBACK_DAYS` (30). Late
events, backfills and repairs change a day's fingerprint, so they reach
BigQuery by the same path. One sync runs at a time (advisory lock
`7_201_003`). The table requires a date filter in every query.

### Orchestration code map (M5)
```mermaid
flowchart LR
    DAG1[dags/auth_events_incremental.py] --> SH[dags/_shared.py<br/>Connections/Variables → Settings,<br/>DEFAULT_ARGS, alert callback]
    DAG2[dags/auth_events_maintenance.py] --> SH
    DAG1 --> OR[pipeline/orchestration.py<br/>run_interval, is_backfill,<br/>extract_step, load_step]
    DAG2 --> MA[pipeline/maintenance.py<br/>previous_day, check_health,<br/>apply_retention]
    DAG2 --> RP[pipeline/run_pipeline.py]
    SH --> AL[pipeline/alerts.py]
    OR --> RE[run_extract.py] & RP
    OR --> RU[runs.py<br/>start/resume/finish/fail_run]
    DAG1 --> BS[pipeline/bigquery_sync.py<br/>M6: changed_days, export_day,<br/>load_day, record_sync]
```
Only `dags/` imports Airflow; everything under `pipeline/` is unit-tested
without it (ADR 0001).

**Events API behaviour (verified in M1, ADR 0015).** Keycloak 26.8.3 filters by
epoch milliseconds with both bounds inclusive, orders by time only (no
tie-breaker), pages with `first`/`max` (default 100), and gives every event a
stable UUID `id`. Same-millisecond events occur, so the extractor pages **by
time, not by offset**: when a page is full it fetches the whole last
millisecond in one request and continues after it.

```mermaid
flowchart TD
    S[cursor = window start] --> R["GET events: dateFrom=cursor, dateTo=end-1,<br/>direction=asc, first=0, max=N"]
    R --> F{page full?}
    F -- no --> D[keep all rows, done]
    F -- yes --> K["t = time of last row<br/>keep rows with time < t"]
    K --> T["GET all events at exactly t<br/>(dateFrom=dateTo=t, max=-1)"]
    T --> C[cursor = t + 1] --> R
```

### Watermark and extract window (built in M2, ADR 0018)
The watermark is the end of the last window whose events were fully loaded.
It moves forward only in the same database transaction that loads the rows
(M4), and only forward (`GREATEST(old, new)`), so a backfill of an old window
can never move it backwards. A run owning `[interval_start, interval_end)` reads
`[min(watermark, interval_start) - overlap, interval_end)`:

| Situation | Watermark | Interval | Window read |
|---|---|---|---|
| Normal run | 10:30 | [10:30, 10:45) | [10:20, 10:45) |
| Two earlier runs failed | 10:00 | [10:30, 10:45) | [09:50, 10:45): the gap refills itself |
| Backfill of an old interval | ignored | [Dec 18 09:00, 09:15) | [08:50, 09:15) |
| Very first run | none | [10:30, 10:45) | [10:45 - 24 h - 10 min, 10:45) |

### Extract code map (M2)
```mermaid
flowchart LR
    CLI["python -m pipeline extract<br/>(Airflow task extract)"] --> RE[run_extract.py]
    RE --> ST[state.py<br/>get_watermark]
    RE --> WI[window.py<br/>compute_window]
    RE --> EX[extract.py<br/>fetch_window: time paging + ties]
    EX --> KC[keycloak_client.py<br/>token cache, retries, timeouts]
    RE --> RL[raw_landing.py<br/>land_pages, one transaction per stream]
    EX --> KE[keys.py<br/>event_key for dedupe]
```
The Admin API client retries network errors, timeouts, 429 and 5xx up to
`HTTP_MAX_ATTEMPTS` (default 4) with exponential backoff and jitter (honouring
`Retry-After`), renews the token once on a 401, and fails immediately on other
4xx. Every response is checked: rows inside the requested range, ascending
order, a JSON list; anything else stops the run (`ExtractError`).

### Transform and validation code map (M3, ADR 0020, ADR 0021)
```mermaid
flowchart LR
    CLI["python -m pipeline transform<br/>(inside Airflow task load)"] --> RT[run_transform.py]
    RT --> RL[raw_landing.py<br/>read_pages, read_window]
    RT --> TS[transform.py<br/>stage_events: lenient]
    TS --> VA[validate.py<br/>16 rules → valid / quarantined]
    VA --> QU[quarantine.py<br/>replace_quarantine]
    VA --> TF[transform.py<br/>finalise: category, username,<br/>hashed IP, minimised details]
    TF --> PR[privacy.py<br/>HMAC-SHA256 with IP_HASH_KEY]
    RT --> OUT[clean rows → load in M4]
```
The transform reads only from `raw_events`, so it can be re-run (replayed)
for any run still in raw. Raw IPs never leave the raw layer and the
quarantine: the transform replaces them with keyed hashes, and typed
usernames are kept (hashed) only when Keycloak matched no user. Rules and
reasons: `DATA_QUALITY.md`.

### Load code map (M4, ADR 0022, ADR 0023)
```mermaid
flowchart LR
    CLI["python -m pipeline run / load<br/>(Airflow tasks extract + load)"] --> RP[run_pipeline.py]
    RP --> RU[runs.py<br/>start / finish / fail<br/>own commits]
    RP --> RE[run_extract]
    RP --> RT[run_transform]
    RP --> CL["load.commit_load<br/>ONE transaction"]
    CL --> PA[partitions.py<br/>ensure day partitions]
    CL --> LR["load_rows<br/>COPY → temp staging →<br/>upsert IS DISTINCT FROM"]
    CL --> WM[state.advance_watermark<br/>GREATEST]
```
Connections are autocommit; every atomic unit is an explicit transaction
block. Crash tests inject failures at each step and kill the process
mid-load. Guarantees and failure scenarios: `IDEMPOTENCY_AND_LATE_DATA.md`.

## 3b. Source and simulator (built in M1)

```mermaid
flowchart LR
    subgraph sim[simulator container, stdlib only]
        P[scenarios.py<br/>seeded plan of timed actions] --> RU[runner.py<br/>8 threads, on schedule]
    end
    RU -->|password / refresh grant, logout<br/>X-Forwarded-For: fake IP| TOK[OIDC endpoints]
    RU -->|admin-cli token as fake staff| ADM[Admin REST API]
    TOK & ADM --> KC[(Keycloak events +<br/>admin events, 7-day expiry)]
    PE[pipeline-extractor<br/>view-events, view-users,<br/>kc-admin-api scope] -->|read only| KC
```
Modes: normal, spike (10× the visits from a crowd of 10× the people, M9, ADR 0028), quiet,
brute-force, spray (M7), admin (ADR 0016). All
identities are synthetic: RFC 2606 email domain, RFC 5737 IP ranges.

## 4. DAG 2: `auth_events_daily_summary` (hourly at :07, built in M7)

```mermaid
flowchart LR
    F[(fact_auth_events)] --> RB["rebuild (one task)<br/>days D-2..D, one REPEATABLE READ<br/>transaction, lock 7_201_004"]
    RB --> H[(summary_logins_hourly)]
    RB --> U[(summary_user_failures_daily)]
    RB --> AD[(summary_admin_actions_daily)]
    RB --> S[(suspicious_activity<br/>brute_force_user,<br/>password_spray_ip)]
    H & U & AD & S --> GF[Grafana<br/>as dashboard_reader]
    F -->|"live tiles, last 24 h"| GF
```
For each table: `DELETE` the 3 days, then `INSERT ... SELECT` them from the
fact table (`sql/summaries/`). Rebuilding instead of updating makes it
idempotent, and late events, the 00:30 reconciliation and backfills reach the
report within the hour. Rules use sliding windows: 10 failures in 10 minutes
on one account; 5 accounts in 1 hour from one IP. Details: ADR 0027.

| Setting | Value | Why |
|---|---|---|
| schedule | `CronTriggerTimetable("7 * * * *")` | Daily-grain tables, refreshed hourly so today's report and new findings appear within the hour; :07 is after the :00 load |
| lookback | 3 days (D-2..D) | Covers late commits, the reconciliation of yesterday and short outages |
| `catchup` / `max_active_runs` | False / 1 | Every run recomputes the same days from scratch; old runs add nothing |

## 5. Key run sequences

### 5.1 A normal 15-minute run
```mermaid
sequenceDiagram
    participant AF as Airflow scheduler
    participant EX as extract
    participant KC as Keycloak Admin API
    participant WH as Warehouse (PostgreSQL)
    AF->>EX: run for interval [10:30, 10:45)
    EX->>WH: read watermark (10:30)
    EX->>KC: get token (client credentials)
    loop pages by time until a short page
        EX->>KC: GET events dateFrom=cursor (starts 10:20, overlap 10 min), max=100
        KC-->>EX: page of events (JSON)
        EX->>KC: if the page was full: GET all events in its last millisecond
    end
    EX->>WH: insert every response into raw_events (one transaction)
    EX->>WH: transform + validate (bad rows -> quarantine)
    EX->>WH: BEGIN, stage, INSERT fact ON CONFLICT DO NOTHING,<br/>set watermark = 10:45, COMMIT
    EX->>WH: insert pipeline_runs row (counts, durations, status)
```

### 5.2 A crash after loading but before the watermark update
```mermaid
sequenceDiagram
    participant EX as load task
    participant WH as Warehouse
    EX->>WH: BEGIN
    EX->>WH: INSERT INTO fact ... ON CONFLICT DO NOTHING
    Note over EX: process killed here
    WH-->>WH: transaction never committed -> rolled back<br/>(no rows, watermark unchanged)
    Note over EX: Airflow retries the task
    EX->>WH: BEGIN, same INSERT, watermark update, COMMIT
    Note over WH: rows loaded once, watermark advanced once
```
Because rows and watermark commit together, there is no state in which rows
are loaded but the watermark is not (or the reverse). Even if they were
separate, `ON CONFLICT DO NOTHING` would make the retry harmless: crash tests in
M4 prove 0 duplicates either way.

### 5.3 A late-arriving event
```mermaid
sequenceDiagram
    participant KC as Keycloak
    participant R1 as Run at 10:45
    participant R2 as Run at 11:00
    Note over KC: event happens at 10:41<br/>but becomes visible at 10:47
    R1->>KC: read [10:20, 10:45) - event not visible yet
    R1->>R1: watermark = 10:45
    R2->>KC: read [10:35, 11:00) - overlap covers 10:41
    KC-->>R2: event (time 10:41)
    R2->>R2: loaded. Events already loaded in the overlap<br/>are skipped by the event key
```
Events later than the overlap window are not caught by the incremental run; the
limit and how to widen it are documented in `IDEMPOTENCY_AND_LATE_DATA.md`.

### 5.4 A backfill
```mermaid
sequenceDiagram
    participant U as Operator
    participant AF as Airflow
    participant P as DAG 1 runs
    participant WH as Warehouse
    U->>AF: backfill DAG 1 for 2026-12-01 .. 2026-12-03
    AF->>P: one run per 15-min interval in the range
    P->>WH: load each window (ON CONFLICT DO NOTHING)
    P->>WH: watermark = GREATEST(current, window end) - never moves back
    Note over WH: rows already present are skipped -> no duplicates
```
Keycloak only keeps events until its configured expiry, so a backfill cannot go
further back than that; beyond it, replay from `raw_events`.

## 6. Data model (draft; built tables are in DATA_MODEL.md)

```mermaid
erDiagram
    raw_events {
        bigint raw_id PK
        text run_id
        text stream "user or admin"
        timestamptz window_start
        timestamptz window_end
        text page_kind "page or tie"
        int page_number
        jsonb request_params
        int event_count
        jsonb payload "API response, unchanged"
        timestamptz fetched_at
        timestamptz landed_at
    }
    fact_auth_events {
        date event_date PK "partition key, UTC day"
        text event_key PK
        text stream "user or admin"
        text event_id
        timestamptz event_time "UTC"
        text realm
        text realm_id
        text event_type
        text category "success|failure|token|logout|admin_action"
        text client_id
        text user_id "admin: the actor"
        text username "from user lookup"
        text username_attempt_hash "HMAC, unmatched only"
        text session_id
        text ip_hash "HMAC-SHA256"
        text error
        jsonb details "allow-listed"
        text run_id
    }
    quarantine_events {
        bigint quarantine_id PK
        text run_id
        text stream
        text event_key
        text_array rule_ids "never empty"
        jsonb event "as received"
        timestamptz event_time
        timestamptz quarantined_at
    }
    pipeline_state {
        text stream PK
        timestamptz watermark
        timestamptz updated_at
        text updated_by_run
    }
    pipeline_runs {
        text run_id PK
        timestamptz window_start
        timestamptz window_end
        int rows_extracted
        int rows_loaded
        int rows_quarantined
        int duplicates_skipped
        jsonb step_durations_ms
        text status
    }
    raw_events ||--o{ fact_auth_events : "transformed into"
    pipeline_runs ||--o{ raw_events : run_id
    pipeline_runs ||--o{ quarantine_events : run_id
```
Exact columns, types and summary tables are finalised in `DATA_MODEL.md` as
each milestone builds them.

### Partitioning and clustering
- PostgreSQL: `fact_auth_events` is range-partitioned by `event_date`, one
  partition per day, plus a default partition. Primary key
  `(event_date, event_key)`; PostgreSQL requires the partition column in unique
  keys of partitioned tables.
- BigQuery (built in M6): partitioned by `event_date` (DAY), clustered by
  `realm, event_type`, partition filter required. Written one partition at a
  time with `WRITE_TRUNCATE` load jobs (ADR 0026).

## 7. Planned decisions (ADR written when verified)
None open. IP privacy was decided in M3 (ADR 0020), the upsert policy in M4
(ADR 0022), the BigQuery copy in M6 (ADR 0026), and summaries, rules and the
dashboard in M7 (ADR 0027).
