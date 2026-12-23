-- 005: daily summaries, suspicious activity, and a read-only role for the
-- dashboard (ADR 0027).
--
-- Plain English: the warden's report. Every hour the last 3 days of the report
-- are rewritten from the register (fact_auth_events), so an entry the guard
-- wrote late still ends up in the right day's report.
--
-- Every table is keyed by event_date first: the rebuild deletes and re-inserts
-- whole days (pipeline/summaries.py), in one transaction.

-- Logins per hour and realm (people's logins; CLIENT_LOGIN = service accounts).
CREATE TABLE summary_logins_hourly (
    event_date date NOT NULL,
    hour_start timestamptz NOT NULL,          -- UTC hour
    realm text NOT NULL,
    logins integer NOT NULL,                  -- LOGIN
    login_failures integer NOT NULL,          -- LOGIN_ERROR
    client_logins integer NOT NULL,           -- CLIENT_LOGIN (machines)
    token_events integer NOT NULL,            -- category token
    logouts integer NOT NULL,
    admin_actions integer NOT NULL,
    users_logged_in integer NOT NULL,         -- distinct users with a LOGIN
    users_failed integer NOT NULL,            -- distinct users (or unknown names) with a LOGIN_ERROR
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_date, hour_start, realm),
    CHECK (event_date = (hour_start AT TIME ZONE 'UTC')::date)
);

-- Per user and day: logins, failures and the failure rate.
CREATE TABLE summary_user_failures_daily (
    event_date date NOT NULL,
    realm text NOT NULL,
    user_key text NOT NULL,                   -- user_id, or 'unknown:<hash>' for names that don't exist
    username text,
    logins integer NOT NULL,
    failures integer NOT NULL,
    failure_rate numeric(5, 4) NOT NULL CHECK (failure_rate BETWEEN 0 AND 1),
    invalid_credentials integer NOT NULL,
    user_disabled integer NOT NULL,
    user_not_found integer NOT NULL,
    distinct_ips integer NOT NULL,
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_date, realm, user_key)
);

-- Admin changes per day, actor and action (create_user, disable_user, ...).
CREATE TABLE summary_admin_actions_daily (
    event_date date NOT NULL,
    realm text NOT NULL,
    actor_user_id text NOT NULL,
    actor_username text,
    action text NOT NULL,
    actions integer NOT NULL,
    target_users integer NOT NULL,            -- distinct users changed
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_date, realm, actor_user_id, action)
);

-- Patterns worth a look. Thresholds: pipeline/summaries.py (ADR 0027).
CREATE TABLE suspicious_activity (
    event_date date NOT NULL,
    rule text NOT NULL CHECK (rule IN ('brute_force_user', 'password_spray_ip')),
    realm text NOT NULL,
    subject_type text NOT NULL CHECK (subject_type IN ('user', 'ip')),
    subject text NOT NULL,                    -- user_key, or ip_hash
    username text,
    first_seen timestamptz NOT NULL,
    last_seen timestamptz NOT NULL,
    failures integer NOT NULL,                -- all of the subject's login failures that day
    peak integer NOT NULL,                    -- the number that crossed the threshold
    distinct_users integer NOT NULL,
    distinct_ips integer NOT NULL,
    succeeded_after boolean NOT NULL,         -- brute force followed by a successful login
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_date, rule, realm, subject),
    CHECK (first_seen <= last_seen)
);

-- Read-only role for Grafana. Created without a password, so it can't log
-- in until `python -m pipeline migrate` sets DASHBOARD_DB_PASSWORD. Roles are
-- cluster-wide, hence IF NOT EXISTS (the test database shares the cluster).
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dashboard_reader') THEN
        CREATE ROLE dashboard_reader LOGIN;
    END IF;
END
$$;

-- Explicit grants, table by table: a new table is invisible to the dashboard
-- until someone decides it should be. raw_events is NOT granted (it holds
-- raw IPs and typed usernames), nor quarantine_events.event (the same).
GRANT USAGE ON SCHEMA public TO dashboard_reader;
GRANT SELECT ON fact_auth_events, pipeline_runs, pipeline_state, bigquery_sync_state,
    summary_logins_hourly, summary_user_failures_daily, summary_admin_actions_daily,
    suspicious_activity TO dashboard_reader;
GRANT SELECT (quarantine_id, run_id, stream, event_key, rule_ids, event_time, quarantined_at)
    ON quarantine_events TO dashboard_reader;
