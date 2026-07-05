CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    time              TIMESTAMPTZ      NOT NULL,
    portfolio_id        BIGINT           NOT NULL,
    environment       INTEGER          NOT NULL DEFAULT 0,
    futures_json      JSONB,
    spot_json         JSONB,
    total_value       DOUBLE PRECISION NOT NULL DEFAULT 0,
    wallet_balance    DOUBLE PRECISION NOT NULL DEFAULT 0,
    available_balance DOUBLE PRECISION NOT NULL DEFAULT 0,
    snapshot_reason   SMALLINT         NOT NULL DEFAULT 0,
    strategy_id       BIGINT           NULL,
    PRIMARY KEY (time, portfolio_id)
);

SELECT create_hypertable('portfolio_snapshots', 'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_portfolio_id
    ON portfolio_snapshots (portfolio_id, time DESC);
