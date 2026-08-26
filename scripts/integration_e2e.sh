#!/usr/bin/env bash
# End-to-end: TimescaleDB + core-service (HTTP + gRPC) for backtest portfolio flow.
#
# Prerequisites: Go 1.22+, TimescaleDB reachable, Python 3 (for JSON) or jq.
#
# Usage:
#   ./scripts/integration_e2e.sh
#   DATABASE_HOST=127.0.0.1 DATABASE_DBNAME=portfolio ./scripts/integration_e2e.sh
#
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

export DATABASE_HOST="${DATABASE_HOST:-192.168.88.10}"
export DATABASE_PORT="${DATABASE_PORT:-5432}"
export DATABASE_USER="${DATABASE_USER:-postgres}"
export DATABASE_PASSWORD="${DATABASE_PASSWORD:-postgres}"
export DATABASE_DBNAME="${DATABASE_DBNAME:-portfolio}"
export DATABASE_SSLMODE="${DATABASE_SSLMODE:-disable}"
export SERVER_HTTP_ADDR="${SERVER_HTTP_ADDR:-:18080}"
export SERVER_GRPC_ADDR="${SERVER_GRPC_ADDR:-:18081}"
export BINLOG_PATH="${BINLOG_PATH:-./logs}"

if [[ "$SERVER_HTTP_ADDR" == :* ]]; then
  HTTP_BASE="http://127.0.0.1${SERVER_HTTP_ADDR}"
else
  HTTP_BASE="http://${SERVER_HTTP_ADDR}"
fi
if [[ "$SERVER_GRPC_ADDR" == :* ]]; then
  GRPC_HOSTPORT="127.0.0.1${SERVER_GRPC_ADDR}"
else
  GRPC_HOSTPORT="${SERVER_GRPC_ADDR}"
fi

mkdir -p "$BINLOG_PATH"

STAMP="$(date +%s)-$$"
BT_NAME="e2e-bt-${STAMP}"
USERNAME="e2e-user-${STAMP}"
PASSWORD="integration-pass-${STAMP}"

BIN="${ROOT}/.build/core-service-e2e"
go build -o "$BIN" ./cmd/core-service
go test -tags=integration ./internal/repository ./tests/integration -run 'FundingIncome|OrderModes|SpotOrderModes' -count=1

"$BIN" &
PID=$!
cleanup() {
  kill "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
}
trap cleanup EXIT

# wait for HTTP
HTTP_OK=0
for _ in $(seq 1 60); do
  if curl -sf "${HTTP_BASE}/portfolios?user_id=1" >/dev/null 2>&1; then
    HTTP_OK=1
    sleep 0.3
    break
  fi
  sleep 0.25
done
if [[ "$HTTP_OK" != 1 ]]; then
  echo "ERROR: HTTP server did not become ready at ${HTTP_BASE}" >&2
  exit 1
fi

extract_id() {
  if command -v jq >/dev/null 2>&1; then
    jq -r .portfolio_id
  else
    python3 -c "import sys,json; print(json.load(sys.stdin)['portfolio_id'])"
  fi
}

USER_CREATE_OUTPUT="$(go run ./cmd/integration-grpc-client -addr "$GRPC_HOSTPORT" -scenario create-user -username "$USERNAME" -password "$PASSWORD")"
USER_ID="$(echo "$USER_CREATE_OUTPUT" | awk -F'[ =]' '/user_id=/{print $2}')"
if [[ -z "$USER_ID" ]]; then
  echo "ERROR: failed to create user: ${USER_CREATE_OUTPUT}" >&2
  exit 1
fi
echo "=== gRPC: created user ${USERNAME} (user_id=${USER_ID}) ==="

echo "=== curl: create backtest portfolio context ==="
BT_JSON="$(curl -sS -X POST "${HTTP_BASE}/portfolios" \
  -H 'Content-Type: application/json' \
  -d "{\"user_id\":${USER_ID},\"name\":\"${BT_NAME}\",\"environment\":0}")"
echo "$BT_JSON"
BT_ID="$(echo "$BT_JSON" | extract_id)"

echo "=== gRPC client: backtest scenario (portfolio ${BT_ID}) ==="
go run ./cmd/integration-grpc-client -addr "$GRPC_HOSTPORT" -portfolio "$BT_ID" -user "$USER_ID" -scenario backtest

echo "=== OK: e2e finished (data persisted to TimescaleDB) ==="
