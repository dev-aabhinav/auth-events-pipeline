-- 002: quarantine table for events that fail validation (ADR 0006, ADR 0021).
--
-- A quarantined event never reaches the fact table. It is kept here exactly
-- as Keycloak returned it, with every rule it failed, so it can be inspected,
-- fixed and replayed. One row per (run, event): rerunning the transform for a
-- run replaces that run's rows instead of adding a second copy.

CREATE TABLE quarantine_events (
    quarantine_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id text NOT NULL,
    stream text NOT NULL CHECK (stream IN ('user', 'admin')),
    event_key text NOT NULL,
    -- Machine-readable rule ids, e.g. {invalid_ip, time_in_future}. Never empty:
    -- a row without a reason would be impossible to triage.
    rule_ids text[] NOT NULL CHECK (cardinality(rule_ids) > 0),
    -- The event as received (raw JSON). Contains raw IPs and usernames, so it
    -- follows the raw_events retention, not the fact table's (ADR 0020).
    event jsonb NOT NULL,
    -- Parsed time when it could be parsed; NULL when the time itself was bad.
    event_time timestamptz,
    quarantined_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, stream, event_key)
);

-- Triage queries: "what failed today, and why?"
CREATE INDEX quarantine_events_quarantined_at_idx ON quarantine_events (quarantined_at);
CREATE INDEX quarantine_events_rule_ids_idx ON quarantine_events USING gin (rule_ids);
