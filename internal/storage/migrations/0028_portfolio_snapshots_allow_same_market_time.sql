-- portfolio_snapshots is an audit/event stream. Multiple sessions can legitimately
-- persist snapshots for the same portfolio and market time, especially repeated
-- backtests with the same start_time_ms.
ALTER TABLE portfolio_snapshots
    DROP CONSTRAINT IF EXISTS portfolio_snapshots_pkey;

-- Local databases that already ran the old 0004 migration will not rerun it
-- after the account -> portfolio hard cut, so 0028 must be self-contained.
ALTER TABLE portfolio_snapshots
    ADD COLUMN IF NOT EXISTS session_id TEXT NULL;

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_portfolio_id
    ON portfolio_snapshots (portfolio_id, time DESC);

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_session_time
    ON portfolio_snapshots (session_id, time DESC);
