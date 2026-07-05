DROP INDEX IF EXISTS uq_strategy_sessions_active_portfolio;

CREATE UNIQUE INDEX uq_strategy_sessions_active_portfolio
    ON strategy_sessions (portfolio_id)
    WHERE status IN (3, 4);
