ALTER TABLE strategy_sessions
    ADD COLUMN IF NOT EXISTS leverage DOUBLE PRECISION;

UPDATE strategy_sessions
SET leverage = 1
WHERE leverage IS NULL OR leverage <= 0;

ALTER TABLE strategy_sessions
    ALTER COLUMN leverage SET DEFAULT 1;

ALTER TABLE strategy_sessions
    ALTER COLUMN leverage SET NOT NULL;

ALTER TABLE strategy_sessions
    DROP CONSTRAINT IF EXISTS chk_strategy_sessions_leverage;

ALTER TABLE strategy_sessions
    ADD CONSTRAINT chk_strategy_sessions_leverage CHECK (leverage > 0);
