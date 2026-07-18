CREATE TABLE IF NOT EXISTS spot_session_risk_facts (
    snapshot_id text PRIMARY KEY,
    session_id text NOT NULL,
    portfolio_id bigint NOT NULL,
    venue_id bigint NOT NULL,
    user_id bigint NOT NULL,
    exchange smallint NOT NULL,
    environment smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    captured_at timestamp with time zone NOT NULL,
    facts_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_spot_session_risk_facts_environment CHECK (environment = ANY (ARRAY[0, 1, 2])),
    CONSTRAINT chk_spot_session_risk_facts_market CHECK (market = 1),
    CONSTRAINT uq_spot_session_risk_facts_route UNIQUE (session_id, venue_id, exchange, market, symbol)
);

CREATE INDEX IF NOT EXISTS idx_spot_session_risk_facts_session
    ON spot_session_risk_facts (session_id, user_id, captured_at DESC);
