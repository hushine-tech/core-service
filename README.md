# core-service

Core gRPC service for users, portfolios, wallet snapshots, orders, sessions, reconciliation, and notification delivery.

**Registry RPCs** (for BFFs such as `quant-handler`): `CreatePortfolio`, `ListPortfolios`, and `GetPortfolio` expose the same persistence rules as HTTP `/portfolios` but **never return** API credentials in responses.

**Symbol catalog RPC:** `ListSymbols` returns cached **USDT spot** and **USDT-M perpetual** symbols from public Binance `exchangeInfo` (refreshed on TTL, default **6h**). Override with `EXCHANGE_SYMBOL_CACHE_TTL` using a Go duration such as `24h`.

## Strategy leverage preflight, admission, and rollback

`PreflightStrategySession` is strictly read-only. It re-resolves Portfolio and
Venue routes and uses the Futures adapter GET path to report each strategy
target's `effective_leverage`, `leverage_source`, current value, and
`change_required`. It does not acquire admission, call the Binance leverage
POST endpoint, mutate the launch journal/outbox, or create Session facts.

`CommitStrategySessionStart` is the only strategy-start RPC that may acquire
per-target admission, change Binance leverage, and create the coordinated
Session. It validates the prepared per-target intents. For Demo it:

1. acquires the unique holder for
   `(exchange, environment, credential_fingerprint, market, symbol)`;
2. processes targets in stable route/symbol order;
3. reads current leverage, durably records rollback obligation before a set,
   sets only mismatches, and reads every target back;
4. on failure, rolls changed targets back in reverse order and reads them back;
5. after all targets are confirmed, atomically inserts the pending Session and
   its `strategy_session_target_facts`, transfers admissions to `session_id`,
   and commits the launch operation.

Backtest (`environment=0`) performs no Binance call and acquires no live
admission; it commits simulated confirmed target facts. Spot has no leverage
fact. Live (`environment=2`) remains rollout guarded, and OKX execution remains
fail closed.

Launch and recovery state is durable in `strategy_launch_operations`,
`strategy_leverage_apply_attempts`, `strategy_target_admissions`, and
`strategy_session_target_facts`. An unconfirmed rollback returns
`LEVERAGE_ROLLBACK_FAILED`, keeps the operation/admission
`recovery_required`, and atomically writes one
`strategy_leverage_notification_outbox` event deduplicated by
`launch_operation_id`; delivery failure cannot erase the recovery state.

The fresh portfolio schema is created by
`internal/storage/migrations/0001_current_schema_baseline.sql`; the `0000`
file creates the migration ledger. The baseline contains the launch journal,
apply attempts, target admissions, per-target Session facts, and notification
outbox. Session Get/List responses expose leverage only through per-target
facts. Successful Session termination releases admission but does not restore
exchange leverage.

Runtime loss moves running/stopping Sessions to `recoverable` while retaining
their admissions. A Resume start must explicitly provide `resume_session_id`;
ordinary starts never infer a predecessor. `BeginStrategyLaunch` locks the
Portfolio and verifies that the predecessor has the same user, Portfolio,
environment, and strategy and is stopped/recoverable. The same transaction
changes a recoverable predecessor to stopped with
`SESSION_SUPERSEDED_BY_RESUME`, releases its holders, and acquires the new
launch holders. If any new admission conflicts, the transaction rolls back and
the predecessor remains recoverable.

## Development

```bash
make proto
make tidy
make test
make run
```

## Integration (TimescaleDB + curl + gRPC)

- **Create DB + tables (no local `psql` required):** `make ensure-db` runs `go run ./cmd/ensure-portfolio-db`. It uses `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, and `PGDATABASE_ADMIN`; `PGDATABASE_PORTFOLIO` selects the created database and defaults to `portfolio`.
- **Service database configuration:** use `DATABASE_HOST`, `DATABASE_PORT`, `DATABASE_USER`, `DATABASE_PASSWORD`, `DATABASE_DBNAME`, and `DATABASE_SSLMODE` (or the matching `database` YAML section).
- **Mock Binance (no real API):** set `EXCHANGE_MOCK_BINANCE=true` for live/testnet fetch paths.
- **Go test (in-process HTTP + gRPC, same DB):** `make test-integration` (or `go test -tags=integration -v ./tests/integration/...`).
- **Shell e2e (curl creates portfolios, then `integration-grpc-client`):** `make e2e` or `./scripts/integration_e2e.sh`.

```bash
make ensure-db
export DATABASE_HOST=127.0.0.1
export DATABASE_PORT=5432
export DATABASE_USER=postgres
export DATABASE_PASSWORD=postgres
export DATABASE_DBNAME=portfolio
export DATABASE_SSLMODE=disable
make test-integration
# or
make e2e
```
