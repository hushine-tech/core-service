CREATE TABLE IF NOT EXISTS strategy_leverage_notification_outbox (
    dedupe_key text PRIMARY KEY,
    operation_id text NOT NULL UNIQUE,
    user_id bigint NOT NULL,
    portfolio_id bigint NOT NULL,
    event_type text NOT NULL,
    affected_symbols text[] NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    claim_token text DEFAULT ''::text NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    claimed_at timestamp with time zone,
    delivered_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT strategy_leverage_notification_outbox_operation_id_fkey
        FOREIGN KEY (operation_id)
        REFERENCES strategy_launch_operations(operation_id)
        ON DELETE RESTRICT,
    CONSTRAINT strategy_leverage_notification_outbox_user_id_fkey
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE RESTRICT,
    CONSTRAINT strategy_leverage_notification_outbox_portfolio_id_fkey
        FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE RESTRICT,
    CONSTRAINT chk_strategy_leverage_notification_outbox_identity
        CHECK (
            btrim(dedupe_key) <> ''
            AND operation_id = dedupe_key
            AND event_type = 'strategy.leverage_rollback_failed'
        ),
    CONSTRAINT chk_strategy_leverage_notification_outbox_symbols
        CHECK (
            cardinality(affected_symbols) > 0
            AND array_position(affected_symbols, NULL) IS NULL
        ),
    CONSTRAINT chk_strategy_leverage_notification_outbox_status
        CHECK (status IN ('pending', 'delivering', 'retry', 'delivered')),
    CONSTRAINT chk_strategy_leverage_notification_outbox_attempts
        CHECK (attempt_count >= 0),
    CONSTRAINT chk_strategy_leverage_notification_outbox_delivery
        CHECK (
            (status = 'delivering' AND btrim(claim_token) <> '' AND claimed_at IS NOT NULL)
            OR (status = 'delivered' AND btrim(claim_token) = '' AND delivered_at IS NOT NULL)
            OR (status IN ('pending', 'retry') AND btrim(claim_token) = '' AND delivered_at IS NULL)
        )
);

CREATE INDEX IF NOT EXISTS idx_strategy_leverage_notification_outbox_drain
    ON strategy_leverage_notification_outbox (next_attempt_at, created_at)
    WHERE status IN ('pending', 'retry', 'delivering');
