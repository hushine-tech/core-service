package service

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/order/executor"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

// TestFuturesMarketLimitRiskLifecycleControlUnchanged is the named release
// guard for shared order-service boundaries touched by the Spot work. It keeps
// Futures MARKET/LIMIT normalization, risk ordering, audit persistence, and
// lifecycle delivery in one selectable contract.
func TestFuturesMarketLimitRiskLifecycleControlUnchanged(t *testing.T) {
	t.Run("market fill retains route audit and lifecycle facts", func(t *testing.T) {
		meta := testOrderMeta(environmentBacktest)
		router := &stubRouterExec{result: executor.OrderResult{
			ExchangeOrderID:           "futures-market-order",
			ClientOrderID:             exchangeEchoClientOrderID,
			Symbol:                    "ETHUSDT",
			Side:                      "BUY",
			Status:                    "FILLED",
			OrigQtyDecimal:            "1.00000000",
			ExecutedQtyDecimal:        "1.00000000",
			RemainingQtyDecimal:       "0.00000000",
			AvgPriceDecimal:           "2500.00000000",
			CumulativeQuoteQtyDecimal: "2500.00000000",
			Fills: []executor.FillResult{{
				ExchangeTradeID:  "futures-market-trade",
				ExchangeOrderID:  "futures-market-order",
				Symbol:           "ETHUSDT",
				QtyDecimal:       "1.00000000",
				FillPriceDecimal: "2500.00000000",
				QuoteQtyDecimal:  "2500.00000000",
				FeeDecimal:       "1.00000000",
				FeeAsset:         "USDT",
				TradeTime:        time.UnixMilli(1700000000003).UTC(),
			}},
		}}
		repo := &stubRepo{}
		svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
		req := testPlaceOrderRequest()
		req.StrategyId = 91
		req.SessionId = "futures-market-session"
		req.IntentId = "futures-market-intent"

		resp, err := svc.PlaceOrder(context.Background(), req)
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if resp.GetAttemptStatus() != attemptStatusAccepted || resp.GetOrder() == nil || len(resp.GetFillDeltas()) != 1 {
			t.Fatalf("response = %#v, want accepted order with one fill", resp)
		}
		if router.lastReq.OrderType != "MARKET" || router.lastReq.Market != marketPerpetualFutures {
			t.Fatalf("executor request = %#v, want Futures MARKET", router.lastReq)
		}
		if len(repo.intents) != 1 || len(repo.attempts) != 1 || len(repo.orders) != 1 || len(repo.fills) != 1 || len(repo.events) != 1 {
			t.Fatalf("audit counts intents=%d attempts=%d orders=%d fills=%d events=%d", len(repo.intents), len(repo.attempts), len(repo.orders), len(repo.fills), len(repo.events))
		}
		order := repo.orders[0]
		fill := repo.fills[0]
		event := repo.events[0]
		if order.Market != marketPerpetualFutures || order.Exchange != exchangeBinance || order.SessionID != req.GetSessionId() || order.CumulativeQuoteQtyDecimal != "2500.00000000" {
			t.Fatalf("persisted order route/exact facts = %#v", order)
		}
		if fill.ExchangeTradeID != "futures-market-trade" || fill.QuoteQtyDecimal != "2500.00000000" || fill.FeeAsset != "USDT" {
			t.Fatalf("persisted fill facts = %#v", fill)
		}
		if event.Market != marketPerpetualFutures || event.Exchange != exchangeBinance || event.SessionID != req.GetSessionId() || event.FillDelta.ExchangeTradeID != fill.ExchangeTradeID {
			t.Fatalf("lifecycle event facts = %#v", event)
		}
	})

	t.Run("limit remains open and defaults to GTC", func(t *testing.T) {
		meta := testOrderMeta(environmentBacktest)
		price := "2600.00000000"
		router := &stubRouterExec{result: executor.OrderResult{
			ExchangeOrderID:           "futures-limit-order",
			ClientOrderID:             exchangeEchoClientOrderID,
			Symbol:                    "ETHUSDT",
			Side:                      "SELL",
			Status:                    "NEW",
			OrigQtyDecimal:            "2.00000000",
			ExecutedQtyDecimal:        "0.00000000",
			RemainingQtyDecimal:       "2.00000000",
			AvgPriceDecimal:           "0.00000000",
			PriceDecimal:              &price,
			CumulativeQuoteQtyDecimal: "0.00000000",
		}}
		repo := &stubRepo{}
		svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
		req := testPlaceOrderRequest()
		req.Side = "SELL"
		req.QtyDecimal = "2.00000000"
		req.OrderType = "LIMIT"
		req.PriceDecimal = &price
		req.StrategyId = 92
		req.SessionId = "futures-limit-session"

		resp, err := svc.PlaceOrder(context.Background(), req)
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if resp.GetOrder() == nil || resp.GetOrder().GetStatus() != "NEW" || resp.GetOrder().GetRemainingQtyDecimal() != "2.00000000" {
			t.Fatalf("response order = %#v, want open limit", resp.GetOrder())
		}
		if router.lastReq.OrderType != "LIMIT" || router.lastReq.TimeInForce != "GTC" || router.lastReq.Market != marketPerpetualFutures {
			t.Fatalf("executor request = %#v, want Futures LIMIT/GTC", router.lastReq)
		}
		if len(repo.fills) != 0 || len(repo.events) != 0 {
			t.Fatalf("open limit created fills/events: fills=%d events=%d", len(repo.fills), len(repo.events))
		}
	})

	t.Run("risk rejection precedes execution and remains audited", func(t *testing.T) {
		meta := testOrderMeta(environmentDemo)
		router := &stubRouterExec{}
		repo := &stubRepo{}
		gate := &stubRiskGate{decision: orderrisk.Decision{
			Status:     orderrisk.DecisionReject,
			ReasonCode: "FUTURES_RISK_REJECTED",
			Violations: []orderrisk.Violation{{Code: "FUTURES_RISK_REJECTED", Message: "fixture rejection"}},
		}}
		svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
		svc.SetRiskGate(gate)
		req := testPlaceOrderRequest()
		req.StrategyId = 93
		req.SessionId = "futures-risk-session"

		resp, err := svc.PlaceOrder(context.Background(), req)
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if resp.GetAttemptStatus() != attemptStatusRiskRejected || gate.calls != 1 || router.executeCalls != 0 {
			t.Fatalf("response=%#v risk_calls=%d execute_calls=%d", resp, gate.calls, router.executeCalls)
		}
		if len(repo.intents) != 1 || len(repo.attempts) != 1 || len(repo.orders) != 0 || len(repo.fills) != 0 || len(repo.events) != 0 {
			t.Fatalf("risk audit counts intents=%d attempts=%d orders=%d fills=%d events=%d", len(repo.intents), len(repo.attempts), len(repo.orders), len(repo.fills), len(repo.events))
		}
		if repo.intents[0].RejectCode != "FUTURES_RISK_REJECTED" || repo.attempts[0].RiskStatus != string(orderrisk.DecisionReject) {
			t.Fatalf("risk audit facts intent=%#v attempt=%#v", repo.intents[0], repo.attempts[0])
		}
	})
}
