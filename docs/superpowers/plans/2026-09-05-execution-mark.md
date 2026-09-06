# Execution Mark Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Feed real timestamped execution mark observations into isolated opening-margin calculations without overwriting local wallets.

**Architecture:** Binance owns public-price collection. Canonical per-fill facts survive persistence, protobuf and runtime routing. The wallet validates facts before allocating cash and keeps its existing local formulas.

**Tech Stack:** Go, PostgreSQL/TimescaleDB, protobuf, Python/pytest, Docker coverage runtime.

**Spec:** docs/superpowers/specs/2026-09-05-execution-mark-design.md

## Global Constraints

- No exchange wallet snapshot overwrite or reconciliation tolerance increase.
- Binance protocol logic remains in the Binance plugin; generic services only transport canonical facts.
- One shared public connection/cache per environment; no REST query per fill.
- Select only a sample at or before trade time, aged at most 2500 ms; bound cache history to ten minutes.
- Persist executed fills even when a usable mark is unavailable; never invent a historical mark from the current price.
- Preserve dirty wallet changes, strategy behavior, leverage, modes, credentials and open positions.
- Existing Session stays stopped during implementation; no live trading or destructive database operations.

### Task 1: Binance mark facts and durable canonical transport

**Files:**
- Create `internal/exchange/binance/execution_mark.go`, `execution_mark_test.go`.
- Modify `internal/exchange/adapter/capabilities.go`, Binance factory/order executor/order state/user-data adapters, and their tests.
- Modify `proto/order_service.proto`, generated `gen/orderv1`, canonical lifecycle/executor conversions, `internal/order/repository/repository.go`, `timescale.go`, migration, `internal/order/service/grpc.go` and tests.
- Modify shutdown wiring only as required to close the plugin-owned connection.

**Interfaces:**
Produces `adapter.ExecutionMark { PriceDecimal string; ObservedAt time.Time; ReceivedAt time.Time; Source string }` and `FillDelta.ExecutionMark *ExecutionMark`. Protobuf `ExecutionMarkEntry { string price_decimal = 1; google.protobuf.Timestamp observed_at = 2; google.protobuf.Timestamp received_at = 3; string source = 4; }`; `OrderFillEntry.execution_mark = 27`, `FillDeltaEntry.execution_mark = 14`. Source is `binance_mark_price_stream_1s`.

- [ ] Write behavioral RED tests: insert samples at 1000ms price100, 2000ms price101; lookup a fill at1500ms must yield100, not101. A fill at4000ms must reject the1000ms-only sample. Reject invalid price/zero times, isolate symbols and environment caches. Use a local WebSocket server for the connection test; no exchange calls.
- [ ] Run focused Go tests and record the expected missing implementation failure.
- [ ] Implement bounded, thread-safe public subscription/cache with reconnect backoff and cancellation. Warm isolated openings before order transmission (bounded wait); attach observations on sync fills, async fills and recovery. Do not reject or lose an already executed fill when enrichment is unavailable. Cache lookup never queries REST or substitutes a future sample.
- [ ] Add canonical/proto fields and a nullable JSONB execution_mark column through a new additive order migration. Preserve facts in every repository write/read and lifecycle conversion; first valid persisted fact wins across duplicate sync/async/recovery deliveries.
- [ ] Test persistence/proto roundtrip and duplicate replay with distinct per-fill marks. Test no-mark executed fill persists and does not become an order rejection. Spot/backtest behavior remains unchanged.
- [ ] Run `go test ./...`, `go vet ./...`, targeted race test on the collector, and repository integration tests against a dedicated disposable test DB if supported (never drop the user's DB). Generate Go protobuf. Commit only Task 1 files and report commands/results and limits.

### Task 2: Python fill-to-wallet path

**Files:**
- Modify sibling `strategy-service/strategy_service/wallet/order_types.py`, `order_client.py`, `wallet/binance.py`, generated order protobuf and associated tests.
- Modify `strategy-library` OrderUpdateFill type only to preserve the canonical mark fact, using its actual type module after inspection.
- Regenerate affected control-panel Python/Go forwarding protobuf where required; route still passes only runtime_id and explicit venue facts.

**Interfaces:**
Consumes protobuf `execution_mark` from Task 1. Introduce immutable Python `ExecutionMark(price_decimal: str, observed_at: tuple[int,int], received_at: tuple[int,int], source: str)` shared by lifecycle fill and wallet response. OrderResponse carries `execution_mark: ExecutionMark | None`.

- [ ] Write a failing real-protobuf conversion-to-wallet test: initial1000, SHORT .618@806.62, fee.19939646, leverage10, valid mark806.83070477. Assert isolated_wallet49.77993508786 and cross_wallet950.02066845214. Set market/Kline price to a contradictory value to expose fallback.
- [ ] Add multi-fill tests with independent literal expected allocation; replay same trades twice and assert no extra mutation. Missing/stale/future mark on a remote isolated opening must fail before dedup/checkpoint/position/cash mutation; genuine cross/Spot/backtest and isolated closing events remain usable without an opening mark.
- [ ] Run focused tests RED. Implement canonical conversion on sync and async paths, preserving environment and timestamps. Validate mark before `_event_order_payload` mutates trade checkpoints; only require it if some fill quantity opens/increases/reverses into an isolated leg. Use the validated price for `_apply_fill`, never the bar price in that path.
- [ ] Run focused GREEN, then full strategy-service/strategy-library pytest and Go/shell contract tests. Commit owned changes with existing dirty wallet fixes explicitly included only after reviewing them.

### Task 3: Review, coverage deployment and Demo evidence

**Files:**
- Update generated deployment schema with repository generation tooling, relevant deployment notes and runtime coverage build inputs if required.
- Record result in `/Users/xdy/Workplace/hushine/.coverage/manual-test-20260905/isolated-hedge-investigation.md`.

- [ ] Independent review of the complete cross-repository change: source ownership, fail-before-mutation, persistence/replay and exact fill behavior.
- [ ] Build coverage core-service and runtime image. Verify source commits/hashes and worker imports in the new image, apply only additive migration, and restart affected services without closing exchange positions.
- [ ] Check stopped session and modes; start Demo only under the existing retest authorization when new code is ready and no duplicate active session exists. Record baseline and each fill's qty, price, mark sample/time/age, fee, local cash allocation and independent exchange delta. Report raw errors even when thresholds pass.
- [ ] Distinguish completed automated coverage from observed Demo cases and remaining sampling uncertainty. Do not claim exact exchange parity when only a 1s public sample is available.
