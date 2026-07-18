-- Add lossless Spot execution facts and route-qualified idempotency without
-- rewriting the deployed 0001 baseline. The migration runner executes this
-- body and its schema_migrations ledger insert in one transaction.

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS cumulative_quote_qty numeric(38,18);

ALTER TABLE order_fills
    ADD COLUMN IF NOT EXISTS quote_qty numeric(38,18),
    ADD COLUMN IF NOT EXISTS quote_qty_unresolved boolean DEFAULT false NOT NULL;

UPDATE order_fills
SET quote_qty = qty * fill_price,
    quote_qty_unresolved = false
WHERE quote_qty IS NULL
  AND qty IS NOT NULL
  AND fill_price IS NOT NULL;

UPDATE order_fills
SET quote_qty_unresolved = true
WHERE quote_qty IS NULL;

UPDATE orders AS o
SET cumulative_quote_qty = totals.quote_qty
FROM (
    SELECT order_id, SUM(quote_qty) AS quote_qty
    FROM order_fills
    WHERE quote_qty IS NOT NULL
    GROUP BY order_id
) AS totals
WHERE o.order_id = totals.order_id
  AND o.cumulative_quote_qty IS NULL;

ALTER TABLE order_lifecycle_events
    ADD COLUMN IF NOT EXISTS symbol text;

UPDATE order_lifecycle_events AS event
SET symbol = COALESCE(
    NULLIF(BTRIM(event.fill_delta_json ->> 'symbol'), ''),
    NULLIF(BTRIM(event.order_state_json ->> 'symbol'), ''),
    (
        SELECT NULLIF(BTRIM(intent.symbol), '')
        FROM order_intents AS intent
        WHERE intent.intent_id = event.intent_id
        LIMIT 1
    ),
    (
        SELECT NULLIF(BTRIM(intent.symbol), '')
        FROM orders AS linked_order
        JOIN order_intents AS intent ON intent.intent_id = linked_order.intent_id
        WHERE linked_order.order_id = event.order_id
        LIMIT 1
    )
)
WHERE event.symbol IS NULL OR BTRIM(event.symbol) = '';

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = to_regclass('order_lifecycle_events')
          AND conname = 'chk_order_lifecycle_events_new_symbol'
    ) THEN
        ALTER TABLE order_lifecycle_events
            ADD CONSTRAINT chk_order_lifecycle_events_new_symbol
            CHECK (symbol IS NOT NULL AND BTRIM(symbol) <> '') NOT VALID;
    END IF;
END
$migration$;

CREATE TABLE IF NOT EXISTS order_fill_identities (
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    exchange_order_id text NOT NULL,
    exchange_trade_id text NOT NULL,
    fill_id text NOT NULL,
    order_id text NOT NULL,
    first_seen_at timestamp with time zone NOT NULL DEFAULT NOW(),
    last_seen_at timestamp with time zone NOT NULL DEFAULT NOW(),
    CONSTRAINT order_fill_identities_pkey PRIMARY KEY (
        venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id
    ),
    CONSTRAINT chk_order_fill_identities_symbol CHECK (BTRIM(symbol) <> ''),
    CONSTRAINT chk_order_fill_identities_order CHECK (BTRIM(exchange_order_id) <> ''),
    CONSTRAINT chk_order_fill_identities_trade CHECK (BTRIM(exchange_trade_id) <> '')
);

INSERT INTO order_fill_identities (
    venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id,
    fill_id, order_id, first_seen_at, last_seen_at
)
SELECT intent.venue_id, intent.exchange, intent.market, UPPER(intent.symbol),
       fill.exchange_order_id, fill.exchange_trade_id,
       fill.fill_id, fill.order_id, fill.time, fill.time
FROM order_fills AS fill
JOIN orders AS linked_order ON linked_order.order_id = fill.order_id
JOIN order_intents AS intent ON intent.intent_id = linked_order.intent_id
WHERE fill.exchange_order_id IS NOT NULL
  AND BTRIM(fill.exchange_order_id) <> ''
  AND fill.exchange_trade_id IS NOT NULL
  AND BTRIM(fill.exchange_trade_id) <> ''
  AND BTRIM(intent.symbol) <> ''
ON CONFLICT (venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id)
DO UPDATE SET
    fill_id = EXCLUDED.fill_id,
    order_id = EXCLUDED.order_id,
    first_seen_at = LEAST(order_fill_identities.first_seen_at, EXCLUDED.first_seen_at),
    last_seen_at = GREATEST(order_fill_identities.last_seen_at, EXCLUDED.last_seen_at);

DROP INDEX IF EXISTS uidx_order_lifecycle_exchange_trade;
DROP INDEX IF EXISTS uidx_order_lifecycle_event_identity;

CREATE UNIQUE INDEX IF NOT EXISTS uidx_order_lifecycle_exchange_trade_route
    ON order_lifecycle_events (
        venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id
    )
    WHERE symbol IS NOT NULL
      AND BTRIM(symbol) <> ''
      AND exchange_order_id IS NOT NULL
      AND BTRIM(exchange_order_id) <> ''
      AND exchange_trade_id IS NOT NULL
      AND BTRIM(exchange_trade_id) <> '';

CREATE UNIQUE INDEX IF NOT EXISTS uidx_order_lifecycle_event_identity_route
    ON order_lifecycle_events (
        venue_id, exchange, market, symbol, event_identity
    )
    WHERE symbol IS NOT NULL
      AND BTRIM(symbol) <> ''
      AND event_identity IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_order_fill_identities_order
    ON order_fill_identities (order_id, first_seen_at);
