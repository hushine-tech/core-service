-- Durable, restart-safe Spot stop-and-close operations and their admission
-- fences. This is additive; deployed 0001/0002 migrations remain immutable.

CREATE TABLE IF NOT EXISTS spot_close_operations (
    session_id text NOT NULL,
    operation_id text NOT NULL,
    user_id bigint NOT NULL,
    portfolio_id bigint NOT NULL,
    strategy_id bigint NOT NULL,
    request_hash text NOT NULL,
    phase text NOT NULL DEFAULT 'planning',
    status text NOT NULL DEFAULT 'planning',
    failure_code text NOT NULL DEFAULT '',
    failure_message text NOT NULL DEFAULT '',
    reconciliation_run_id text NOT NULL DEFAULT '',
    reconciliation_required boolean NOT NULL DEFAULT false,
    final_response_json jsonb,
    created_at timestamp with time zone NOT NULL DEFAULT NOW(),
    updated_at timestamp with time zone NOT NULL DEFAULT NOW(),
    CONSTRAINT spot_close_operations_pkey PRIMARY KEY (session_id, operation_id),
    CONSTRAINT chk_spot_close_operation_identity CHECK (BTRIM(session_id) <> '' AND BTRIM(operation_id) <> ''),
    CONSTRAINT chk_spot_close_operation_owner CHECK (user_id > 0 AND portfolio_id > 0 AND strategy_id > 0),
    CONSTRAINT chk_spot_close_operation_hash CHECK (BTRIM(request_hash) <> ''),
    CONSTRAINT chk_spot_close_operation_status CHECK (status IN ('planning', 'planned', 'stopped', 'stop_failed'))
);

CREATE TABLE IF NOT EXISTS spot_close_targets (
    session_id text NOT NULL,
    operation_id text NOT NULL,
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    base_asset text NOT NULL,
    planned_qty numeric(38,18),
    status text NOT NULL DEFAULT 'planning',
    code text NOT NULL DEFAULT '',
    message text NOT NULL DEFAULT '',
    intent_id text NOT NULL DEFAULT '',
    client_order_id text NOT NULL DEFAULT '',
    attempt_id text NOT NULL DEFAULT '',
    order_id text NOT NULL DEFAULT '',
    exchange_order_id text NOT NULL DEFAULT '',
    lease_generation bigint NOT NULL DEFAULT 0,
    last_recovery_fact jsonb,
    created_at timestamp with time zone NOT NULL DEFAULT NOW(),
    updated_at timestamp with time zone NOT NULL DEFAULT NOW(),
    CONSTRAINT spot_close_targets_pkey PRIMARY KEY (
        session_id, operation_id, venue_id, exchange, market, base_asset
    ),
    CONSTRAINT fk_spot_close_targets_operation FOREIGN KEY (session_id, operation_id)
        REFERENCES spot_close_operations (session_id, operation_id) ON DELETE RESTRICT,
    CONSTRAINT chk_spot_close_target_route CHECK (
        venue_id > 0 AND exchange = 1 AND market = 1 AND
        BTRIM(symbol) <> '' AND BTRIM(base_asset) <> ''
    ),
    CONSTRAINT chk_spot_close_target_qty CHECK (planned_qty IS NULL OR planned_qty >= 0),
    CONSTRAINT chk_spot_close_target_status CHECK (status IN (
        'planning', 'planned', 'sending', 'submitted', 'recovery_pending',
        'terminal', 'failed', 'already_closed', 'unattempted'
    ))
);

CREATE TABLE IF NOT EXISTS spot_order_admission_leases (
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    base_asset text NOT NULL,
    owner_session_id text NOT NULL,
    owner_operation_id text NOT NULL,
    generation bigint NOT NULL,
    state text NOT NULL DEFAULT 'active',
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone NOT NULL DEFAULT NOW(),
    updated_at timestamp with time zone NOT NULL DEFAULT NOW(),
    CONSTRAINT spot_order_admission_leases_pkey PRIMARY KEY (venue_id, exchange, market, base_asset),
    CONSTRAINT fk_spot_order_admission_lease_owner FOREIGN KEY (owner_session_id, owner_operation_id)
        REFERENCES spot_close_operations (session_id, operation_id) ON DELETE RESTRICT,
    CONSTRAINT chk_spot_order_admission_lease_route CHECK (
        venue_id > 0 AND exchange = 1 AND market = 1 AND BTRIM(base_asset) <> ''
    ),
    CONSTRAINT chk_spot_order_admission_lease_generation CHECK (generation > 0),
    CONSTRAINT chk_spot_order_admission_lease_state CHECK (state IN ('active', 'blocking'))
);

CREATE INDEX IF NOT EXISTS idx_spot_close_operations_portfolio
    ON spot_close_operations (portfolio_id, session_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_spot_close_targets_intent
    ON spot_close_targets (intent_id)
    WHERE BTRIM(intent_id) <> '';

CREATE INDEX IF NOT EXISTS idx_spot_close_targets_exchange_order
    ON spot_close_targets (venue_id, exchange, market, symbol, exchange_order_id)
    WHERE BTRIM(exchange_order_id) <> '';

CREATE INDEX IF NOT EXISTS idx_spot_order_admission_lease_owner
    ON spot_order_admission_leases (owner_session_id, owner_operation_id, generation);
