-- 004: what has been copied to BigQuery, per day (ADR 0026).
--
-- BigQuery holds a copy of fact_auth_events, one partition per day. A day is
-- copied again whenever its fingerprint here differs from the fingerprint of
-- the day's rows in PostgreSQL now: late events, backfills and failed copies
-- all show up as "this day changed" and are repaired by the next sync.
-- Plain English: the warden's photocopy of each register book, with a note of
-- exactly which version of the book was photocopied.

CREATE TABLE bigquery_sync_state (
    target_table text NOT NULL,      -- project.dataset.table: a new target starts from zero
    event_date date NOT NULL,        -- the day (= BigQuery partition)
    fingerprint text NOT NULL,       -- md5 over the day's (event_key, updated_at), in key order
    row_count integer NOT NULL CHECK (row_count >= 0),
    job_id text NOT NULL,            -- BigQuery load job that wrote the partition
    synced_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (target_table, event_date)
);
