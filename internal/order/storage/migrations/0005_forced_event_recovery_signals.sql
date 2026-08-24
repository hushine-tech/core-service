CREATE TABLE IF NOT EXISTS order_recovery_signals (
    order_id text NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    exchange_trade_id text NOT NULL,
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    exchange_order_id text NOT NULL,
    event_type text NOT NULL CHECK (event_type = 'liquidation'),
    exchange_event_time timestamp with time zone NOT NULL,
    consumed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    PRIMARY KEY (order_id, exchange_trade_id)
);

CREATE INDEX IF NOT EXISTS idx_order_recovery_signals_pending
    ON order_recovery_signals (order_id, exchange_trade_id)
    WHERE consumed_at IS NULL;
