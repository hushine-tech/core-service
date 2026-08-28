# Portal wallet bootstrap contract

Last verified: 2026-08-28.

When the quant portal creates a **backtest Venue**, quant-handler accepts only the
current typed wallet payload and converts it to `portfolio_service.proto`. Removed
numeric position direction and Venue-owned leverage are rejected instead of being
silently converted.

**quant-handler:** wallet bootstrap belongs to `CreateVenue` only. It runs when spot or futures is **meaningful** (non-zero free/locked, non-empty assets, non-empty futures positions, or non-zero cross `initial_balance`). Portfolio creation does not seed or overwrite wallet state.

## Futures (`FuturesPosition`)

| Field | Default | Notes |
|-------|---------|--------|
| `initial_balance` | `1000` | Used as isolated “flat” equity seed when `qty` is 0 (matches Python flat position `get_position_equity` ≈ `initial_balance`). |
| `fee_rate` | `0.0004` | Placeholder taker-style rate; backtest can refine later. |
| `qty`, `entry_price`, `mark_price`, `unrealized_pnl` | `0` | Flat book until strategy fills. |
| `position_side` | required | `BOTH` for `one_way`; `LONG` or `SHORT` for each `hedge` leg. Values are exact, upper-case strings. |

Leverage is declared per `ORDER_TARGETS` entry in strategy code. It is not accepted
in the Venue wallet payload. Session admission resolves the declared value and uses
`1x` only when the strategy omits it.

## Futures wallet (`FuturesWallet`)

- `margin_mode`: `isolated` or `cross` (lowercase), as in Python `_VALID_MARGIN_MODES`.
- `position_mode`: `one_way` or `hedge` (underscore), as in Python `_VALID_POSITION_MODES`.
- `initial_balance` (wallet-level): for **cross** margin, pool balance; for **isolated**, often `0` with per-position `initial_balance` funding.

## Spot (`SpotAsset`)

| Field | Default |
|-------|---------|
| `asset` | required base asset such as `BTC` or `USDT`; a trading symbol such as `BTCUSDT` is rejected |
| `free` | required non-negative decimal string |
| `locked` | required non-negative decimal string |
| `avg_entry_price` | `0` or user mark |
| `price` | optional current price decimal; otherwise `avg_entry_price` is used for valuation |

Spot assets must include `USDT`, and duplicate base-asset entries are rejected.

## Total value

For Futures, bootstrap value uses margin balance, then wallet balance, then wallet
`initial_balance`, and finally the sum of per-position initial balances. For Spot,
each asset contributes `(free + locked) * price`, while USDT contributes its quantity
directly. `total_value` is the sum of the two market wallets. The current implementation
is `quant-handler/internal/app/wallet_bootstrap.go`; later runtime aggregation is owned
by `quant-handler/internal/walletagg`.
