INSERT INTO order_intents (
    intent_id, time, updated_at, portfolio_id, venue_id, user_id, strategy_id, session_id,
    environment, exchange, market, symbol, side, position_side, order_type,
    requested_qty, requested_price, status
) VALUES (
    'historical-intent-btc', '2026-07-01T00:00:00Z', '2026-07-01T00:00:00Z',
    11, 22, 33, 44, 'historical-session', 1, 1, 1, 'BTCUSDT', 1, 0, 2,
    9007199254740993.000000000000000000, 0.000000010000000000, 1
);

INSERT INTO order_attempts (
    attempt_id, intent_id, time, updated_at, mark_price, client_order_id, status
) VALUES (
    'historical-attempt-btc', 'historical-intent-btc', '2026-07-01T00:00:01Z',
    '2026-07-01T00:00:01Z', 0.000000010000000000, 'historical-client-btc', 2
);

INSERT INTO orders (
    order_id, exchange_order_id, client_order_id, attempt_id, intent_id,
    orig_qty, executed_qty, remaining_qty, avg_price, price, status, time, updated_at,
    recovery_status
) VALUES (
    'historical-order-btc', '1001', 'historical-client-btc', 'historical-attempt-btc',
    'historical-intent-btc', 9007199254740993.000000000000000000,
    9007199254740993.000000000000000000, 0, 0.000000010000000000,
    0.000000010000000000, 3, '2026-07-01T00:00:02Z', '2026-07-01T00:00:02Z', 'FILLED'
);

INSERT INTO order_fills (
    time, fill_id, exchange_trade_id, order_id, exchange_order_id, attempt_id, intent_id,
    qty, fill_price, fee, fee_asset, status
) VALUES (
    '2026-07-01T00:00:03Z', 'historical-fill-btc', '9001', 'historical-order-btc', '1001',
    'historical-attempt-btc', 'historical-intent-btc',
    9007199254740993.000000000000000000, 0.000000010000000000,
    0.000000010000000000, 'BNB', 1
);

INSERT INTO order_lifecycle_events (
    session_id, portfolio_id, venue_id, intent_id, attempt_id, order_id,
    exchange_order_id, exchange_trade_id, event_type, order_status,
    fill_delta_json, order_state_json, occurred_at,
    environment, exchange, market, position_side, side, event_source, event_identity
) VALUES (
    'historical-session', 11, 22, 'historical-intent-btc', 'historical-attempt-btc',
    'historical-order-btc', '1001', '9001', 'fill', 'FILLED',
    '{"symbol":"BTCUSDT","qty_decimal":"9007199254740993.000000000000000000","fill_price_decimal":"0.000000010000000000","quote_qty_decimal":"90071992.547409930000000000","fee_decimal":"0.000000010000000000","fee_asset":"BNB"}',
    '{"symbol":"BTCUSDT","status":"FILLED","executed_qty_decimal":"9007199254740993.000000000000000000","cumulative_quote_qty_decimal":"90071992.547409930000000000"}',
    '2026-07-01T00:00:03Z', 1, 1, 1, 0, 'BUY', 'rest_recovery', 'historical-event-btc'
);
