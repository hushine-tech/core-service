DROP TABLE strategy_indicator_chunks;
DROP TABLE strategy_indicator_definitions;

ALTER TABLE strategy_sessions
    DROP COLUMN IF EXISTS indicator_finalization_pending;

CREATE TABLE strategy_indicator_definitions (
    session_id text NOT NULL,
    strategy_id bigint DEFAULT 0 NOT NULL,
    stream_key text NOT NULL,
    indicator_key text NOT NULL,
    name text DEFAULT ''::text NOT NULL,
    type text NOT NULL,
    pane text NOT NULL,
    color text DEFAULT ''::text NOT NULL,
    unit text DEFAULT ''::text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    config_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    PRIMARY KEY (session_id, stream_key, indicator_key)
);

CREATE TABLE strategy_indicator_chunks (
    session_id text NOT NULL,
    stream_key text NOT NULL,
    indicator_key text NOT NULL,
    chunk_index integer NOT NULL,
    start_time_ms bigint NOT NULL,
    end_time_ms bigint NOT NULL,
    interval_ms bigint NOT NULL,
    count integer NOT NULL,
    values_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    finalized boolean DEFAULT false NOT NULL,
    PRIMARY KEY (session_id, stream_key, indicator_key, chunk_index)
);

INSERT INTO strategy_indicator_definitions (
    session_id,
    strategy_id,
    stream_key,
    indicator_key,
    name,
    type,
    pane,
    config_json
) VALUES
(
    'session-indicator-v1-upgrade',
    300,
    'binance:spot:BTCUSDT:1m',
    'alpha',
    'Alpha',
    'line',
    'strategy',
    '{}'::jsonb
),
(
    'session-indicator-v1-upgrade',
    300,
    'binance:spot:BTCUSDT:1m',
    'trades',
    'Trades',
    'marker',
    'main',
    '{}'::jsonb
);

INSERT INTO strategy_indicator_chunks (
    session_id,
    stream_key,
    indicator_key,
    chunk_index,
    start_time_ms,
    end_time_ms,
    interval_ms,
    count,
    values_json,
    finalized
) VALUES
(
    'session-indicator-v1-upgrade',
    'binance:spot:BTCUSDT:1m',
    'alpha',
    0,
    1000,
    2000,
    1000,
    2,
    '{"values":[1.0,2.0]}'::jsonb,
    true
),
(
    'session-indicator-v1-upgrade',
    'binance:spot:BTCUSDT:1m',
    'trades',
    0,
    1000,
    2000,
    1000,
    2,
    '{"markers":[{"offset":1,"text":"BUY"}]}'::jsonb,
    true
);

DELETE FROM schema_migrations
WHERE filename = '0005_runtime_indicator_v2.sql';
