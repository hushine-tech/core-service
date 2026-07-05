-- user ownership model: users -> portfolios -> strategies/sessions/snapshots

CREATE TABLE IF NOT EXISTS users (
    id            BIGSERIAL   PRIMARY KEY,
    username      TEXT        NOT NULL,
    password_hash TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_username
    ON users (username);

ALTER TABLE portfolios
    ADD COLUMN IF NOT EXISTS user_id BIGINT;
ALTER TABLE portfolios
    ALTER COLUMN user_id SET NOT NULL;
ALTER TABLE portfolios
    DROP CONSTRAINT IF EXISTS fk_portfolios_user_id;
ALTER TABLE portfolios
    ADD CONSTRAINT fk_portfolios_user_id
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
CREATE INDEX IF NOT EXISTS idx_portfolios_user_id
    ON portfolios (user_id);

ALTER TABLE strategies
    ADD COLUMN IF NOT EXISTS user_id BIGINT;
ALTER TABLE strategies
    ALTER COLUMN user_id SET NOT NULL;
ALTER TABLE strategies
    DROP CONSTRAINT IF EXISTS fk_strategies_user_id;
ALTER TABLE strategies
    ADD CONSTRAINT fk_strategies_user_id
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
CREATE INDEX IF NOT EXISTS idx_strategies_user_id
    ON strategies (user_id);
ALTER TABLE strategies
    DROP CONSTRAINT IF EXISTS strategies_name_version_key;
CREATE UNIQUE INDEX IF NOT EXISTS idx_strategies_user_name_version
    ON strategies (user_id, name, version);

ALTER TABLE strategy_sessions
    ADD COLUMN IF NOT EXISTS user_id BIGINT;
ALTER TABLE strategy_sessions
    ALTER COLUMN user_id SET NOT NULL;
ALTER TABLE strategy_sessions
    DROP CONSTRAINT IF EXISTS fk_strategy_sessions_user_id;
ALTER TABLE strategy_sessions
    ADD CONSTRAINT fk_strategy_sessions_user_id
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
CREATE INDEX IF NOT EXISTS idx_strategy_sessions_user_id
    ON strategy_sessions (user_id, created_at DESC);

ALTER TABLE portfolio_snapshots
    ADD COLUMN IF NOT EXISTS user_id BIGINT;
ALTER TABLE portfolio_snapshots
    ALTER COLUMN user_id SET NOT NULL;
CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_user_time
    ON portfolio_snapshots (user_id, portfolio_id, time DESC);
