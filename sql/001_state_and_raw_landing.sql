-- 001: watermark state and the raw landing area (M2).

-- One row per event stream ('user', 'admin'): the end of the last window whose
-- events were fully loaded ("the clerk's bookmark"). Only the load step
-- (M4) moves it, in the same transaction as the rows it loads.
CREATE TABLE pipeline_state (
    stream          text        PRIMARY KEY CHECK (stream IN ('user', 'admin')),
    watermark       timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    updated_by_run  text        NOT NULL
);

-- Every Keycloak API response, stored unchanged before any transformation, so
-- any run can be replayed (re-transformed and re-loaded) without asking
-- Keycloak again, even after Keycloak has expired the events.
-- One row = one HTTP response (a page, or a "tie" request for one millisecond).
CREATE TABLE raw_events (
    raw_id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          text        NOT NULL,
    stream          text        NOT NULL CHECK (stream IN ('user', 'admin')),
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    page_kind       text        NOT NULL CHECK (page_kind IN ('page', 'tie')),
    page_number     integer     NOT NULL CHECK (page_number >= 0),
    request_params  jsonb       NOT NULL,
    event_count     integer     NOT NULL CHECK (event_count >= 0),
    payload         jsonb       NOT NULL,
    fetched_at      timestamptz NOT NULL,
    landed_at       timestamptz NOT NULL DEFAULT now(),
    CHECK (window_end > window_start),
    -- A run lands each page once; a retried task deletes its run's pages first.
    UNIQUE (run_id, stream, page_number)
);

-- Replay reads by run; retention deletes by age.
CREATE INDEX raw_events_run_stream_idx ON raw_events (run_id, stream);
CREATE INDEX raw_events_fetched_at_idx ON raw_events (fetched_at);
