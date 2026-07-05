CREATE TABLE IF NOT EXISTS strategy_indicator_definitions (
    session_id     TEXT        NOT NULL,
    strategy_id    BIGINT      NOT NULL DEFAULT 0,
    stream_key     TEXT        NOT NULL,
    indicator_key  TEXT        NOT NULL,
    name           TEXT        NOT NULL DEFAULT '',
    type           TEXT        NOT NULL,
    pane           TEXT        NOT NULL,
    color          TEXT        NOT NULL DEFAULT '',
    unit           TEXT        NOT NULL DEFAULT '',
    description    TEXT        NOT NULL DEFAULT '',
    config_json    JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (session_id, stream_key, indicator_key)
);

CREATE INDEX IF NOT EXISTS idx_strategy_indicator_definitions_session
    ON strategy_indicator_definitions (session_id, stream_key);

CREATE TABLE IF NOT EXISTS strategy_indicator_chunks (
    session_id     TEXT        NOT NULL,
    stream_key     TEXT        NOT NULL,
    indicator_key  TEXT        NOT NULL,
    chunk_index    INTEGER     NOT NULL,
    start_time_ms  BIGINT      NOT NULL,
    end_time_ms    BIGINT      NOT NULL,
    interval_ms    BIGINT      NOT NULL,
    count          INTEGER     NOT NULL,
    values_json    JSONB       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (session_id, stream_key, indicator_key, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_strategy_indicator_chunks_window
    ON strategy_indicator_chunks (session_id, stream_key, indicator_key, start_time_ms, end_time_ms);
