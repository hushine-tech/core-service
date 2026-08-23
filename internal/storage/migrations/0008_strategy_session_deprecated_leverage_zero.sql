ALTER TABLE strategy_sessions
    DROP CONSTRAINT IF EXISTS chk_strategy_sessions_leverage;

ALTER TABLE strategy_sessions
    ADD CONSTRAINT chk_strategy_sessions_leverage
    CHECK (leverage >= 0);
