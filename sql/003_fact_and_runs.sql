-- 003: the fact table (one row per valid event, partitioned by day) and run metrics.
--
-- fact_auth_events is the "master register"; each day's rows live in their own
-- partition ("one register book per day"). Partitions are created by the load
-- (pipeline/partitions.py) for the days a batch contains, before inserting.
-- ADR 0007 (partitioning), ADR 0022 (upsert policy).

CREATE TABLE fact_auth_events (
    event_date date NOT NULL,                 -- UTC day of event_time; the partition key
    event_key text NOT NULL,                  -- "<stream>:<id>" (ADR 0017)
    stream text NOT NULL CHECK (stream IN ('user', 'admin')),
    event_id text,
    event_time timestamptz NOT NULL,
    realm text NOT NULL,
    realm_id text NOT NULL,
    event_type text NOT NULL,
    category text NOT NULL
        CHECK (category IN ('success', 'failure', 'token', 'logout', 'admin_action', 'other')),
    client_id text,
    user_id text,                             -- admin events: the actor
    username text,                            -- from the user lookup at load time
    username_attempt_hash text,               -- keyed hash, unmatched attempts only (ADR 0020)
    session_id text,
    ip_hash text,                             -- keyed hash of the IP (ADR 0020)
    error text,
    details jsonb NOT NULL DEFAULT '{}',
    run_id text NOT NULL,                     -- run that inserted or last changed the row
    loaded_at timestamptz NOT NULL DEFAULT now(),   -- first insert
    updated_at timestamptz NOT NULL DEFAULT now(),  -- last real change
    -- The date must match the time, otherwise the row would sit in the wrong book.
    CHECK (event_date = (event_time AT TIME ZONE 'UTC')::date),
    -- A partitioned table's primary key must include the partition column.
    -- event_date is derived from the immutable event time, so (event_date,
    -- event_key) is as unique as event_key alone.
    PRIMARY KEY (event_date, event_key)
) PARTITION BY RANGE (event_date);

-- Safety net: a row for a day without a partition lands here instead of
-- failing the insert. The load always creates the day's partition first, so
-- this should stay empty; the runbook says how to move rows out if it isn't.
CREATE TABLE fact_auth_events_default PARTITION OF fact_auth_events DEFAULT;

-- Indexes declared on the parent are created on every partition automatically.
CREATE INDEX fact_auth_events_time_idx ON fact_auth_events (event_time);
CREATE INDEX fact_auth_events_type_idx ON fact_auth_events (event_date, category, event_type);
-- Suspicious-activity queries (M7): failures per IP and per user.
CREATE INDEX fact_auth_events_ip_idx ON fact_auth_events (ip_hash, event_time);
CREATE INDEX fact_auth_events_user_idx ON fact_auth_events (user_id, event_time);

-- One row per pipeline run (an Airflow retry of the same run updates it).
CREATE TABLE pipeline_runs (
    run_id text PRIMARY KEY,
    status text NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    backfill boolean NOT NULL DEFAULT false,
    interval_start timestamptz,
    interval_end timestamptz,
    attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    events_extracted integer,                 -- unique events read from Keycloak
    rows_inserted integer,                    -- new rows in fact_auth_events
    rows_updated integer,                     -- existing rows whose content changed
    rows_unchanged integer,                   -- already loaded and identical (overlap re-reads)
    rows_quarantined integer,
    watermarks jsonb,                         -- per stream, after the run
    step_seconds jsonb,                       -- {"extract": 1.2, "transform": 0.3, "load": 0.4}
    error text,
    CHECK (interval_end IS NULL OR interval_end > interval_start)
);

CREATE INDEX pipeline_runs_started_at_idx ON pipeline_runs (started_at);
