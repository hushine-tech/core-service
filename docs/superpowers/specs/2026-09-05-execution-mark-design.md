# Execution mark facts for isolated margin

The user approved continuing the diagnosed repair on 2026-09-05. The previous Demo session is stopped. Existing isolated open-loss, proportional release and fee allocation changes must be preserved. This change repairs the missing real execution-price input, not exchange-wallet reconciliation by overwrite.

## Contract and boundaries

Each canonical fill may carry `execution_mark`: exact `price_decimal`, exchange `observed_at`, local `received_at`, and `source`. It is distinct from the strategy's PlaceOrderRequest mark/reference price. The Binance plugin supplies this fact from public mark-price WebSocket samples; generic order persistence and transport merely preserve it. Spot does not require this fact. Backtests retain their simulated price basis.

The Binance plugin shares a public connection/cache per environment, lazily subscribes symbols, bounds history to ten minutes and uses a sample at or before the fill's exchange trade timestamp. Maximum accepted sample age is 2500 ms. Samples after a trade must never be substituted. A sampled mark is not a claim to reproduce the matching engine's exact millisecond mark; source and timestamps remain available for auditing residual drift.

Warm up a symbol before sending an isolated opening order. Missing or stale mark data must not silently fall back to a Kline close. A fill already executed must be persisted even if a mark cannot be resolved. Missing facts prevent isolated opening cash mutation with an explicit `EXECUTION_MARK_UNAVAILABLE` error; they do not erase fills or manufacture success. Full/partial closes do not need an opening mark, nor do cross-only allocations. Recovery reuses persisted facts, never a current price for an old trade. Duplicate deliveries keep the first valid persisted fact immutable.

## Required paths

Synchronous placement, user-data WebSocket fills, REST recovery, persisted lifecycle replay, and multi-fill response conversion must preserve identical facts per trade. New facts are stored on order fills and within lifecycle JSON. Python uses the real OrderResponse dataclass and real generated protobuf in regression tests. No wallet snapshot, isolated wallet value or available balance from Binance may be copied into the running local wallet.

## Verification and operations

Tests cover sample freshness, future samples, environment/symbol separation, reconnect/cancellation, multi-fill with different marks, missing facts before wallet mutation, duplicate replay, partial/full close, hedge legs, cross and Spot regressions. Existing tolerance thresholds remain unchanged; operational evidence reports raw cash differences, not just hard/soft pass flags.

Do not alter the user's strategy, leverage, margin/position modes, API credentials or existing positions. Keep trading stopped while changing binaries. After code and image verification, Demo observation is a separate recorded validation step; do not claim financial parity from unit tests alone.
