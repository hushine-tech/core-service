package service

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	exchangebinance "github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/logger"
	"github.com/hushine-tech/core-service/internal/order/executor"
)

// TestTradingModeMatrixPersistsEveryBinanceOrderOutcome is the durable audit
// boundary for the user-visible Spot/Futures TIF matrix. The exchange is a
// real HTTP mock, while order.v1 persists the resulting intent, attempt,
// exchange-order and fill/lifecycle facts through its normal service path.
func TestTradingModeMatrixPersistsEveryBinanceOrderOutcome(t *testing.T) {
	const (
		fullFill    = "full"
		partialFill = "partial"
		zeroFill    = "zero"
		rejected    = "rejected"
	)
	price := "100"
	cases := []struct {
		name          string
		market        domain.Market
		tif           string
		outcome       string
		wantStatus    string
		wantExecuted  string
		wantOrders    int
		wantFills     int
		wantLifecycle int
		reduceOnly    bool
		side          string
	}{
		{name: "spot GTC full", market: domain.MarketSpot, tif: "GTC", outcome: fullFill, wantStatus: "FILLED", wantExecuted: "1", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "spot GTC partial remains open", market: domain.MarketSpot, tif: "GTC", outcome: partialFill, wantStatus: "PARTIALLY_FILLED", wantExecuted: "0.2", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "spot IOC partial expires remainder", market: domain.MarketSpot, tif: "IOC", outcome: partialFill, wantStatus: "EXPIRED", wantExecuted: "0.2", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "spot FOK full", market: domain.MarketSpot, tif: "FOK", outcome: fullFill, wantStatus: "FILLED", wantExecuted: "1", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "spot FOK zero fill", market: domain.MarketSpot, tif: "FOK", outcome: zeroFill, wantStatus: "EXPIRED", wantExecuted: "0", wantOrders: 1, side: "BUY"},
		{name: "futures GTC full", market: domain.MarketPerpetualFutures, tif: "GTC", outcome: fullFill, wantStatus: "FILLED", wantExecuted: "1", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "futures GTC partial remains open", market: domain.MarketPerpetualFutures, tif: "GTC", outcome: partialFill, wantStatus: "PARTIALLY_FILLED", wantExecuted: "0.2", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "futures IOC partial expires remainder", market: domain.MarketPerpetualFutures, tif: "IOC", outcome: partialFill, wantStatus: "EXPIRED", wantExecuted: "0.2", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "futures FOK full", market: domain.MarketPerpetualFutures, tif: "FOK", outcome: fullFill, wantStatus: "FILLED", wantExecuted: "1", wantOrders: 1, wantFills: 1, wantLifecycle: 1, side: "BUY"},
		{name: "futures FOK zero fill", market: domain.MarketPerpetualFutures, tif: "FOK", outcome: zeroFill, wantStatus: "EXPIRED", wantExecuted: "0", wantOrders: 1, side: "BUY"},
		{name: "futures reduce-only close", market: domain.MarketPerpetualFutures, tif: "GTC", outcome: fullFill, wantStatus: "FILLED", wantExecuted: "1", wantOrders: 1, wantFills: 1, wantLifecycle: 1, reduceOnly: true, side: "SELL"},
		{name: "futures business rejection", market: domain.MarketPerpetualFutures, tif: "GTC", outcome: rejected, wantStatus: "FAILED", wantExecuted: "0", side: "BUY"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockserver.New()
			server := mock.StartHTTP(t)
			defer server.Close()

			if tc.outcome == rejected {
				setTradingMatrixMockScene(t, server.URL, 7)
			} else {
				events := make([]mockserver.BinanceOrderEventStep, 0, 2)
				if tc.outcome != zeroFill {
					qty := 1.0
					if tc.outcome == partialFill {
						qty = 0.2
					}
					events = append(events, mockserver.BinanceOrderEventStep{
						Kind: mockserver.EventRESTTradesComplete,
						Fills: []mockserver.BinanceFill{{
							TradeID: "7001", Qty: qty, Price: 100, Fee: qty * 0.04,
							FeeAsset: "USDT", Time: time.UnixMilli(1_700_000_000_001).UTC(),
						}},
					})
				}
				if tc.tif == "IOC" || tc.outcome == zeroFill {
					events = append(events, mockserver.BinanceOrderEventStep{Kind: mockserver.EventOrderExpired})
				}
				mock.EnqueueScenario(mockserver.BinanceScenario{
					Market: tc.market, Symbol: "BTCUSDT", Side: tc.side,
					PositionSide: "BOTH", OrderType: "LIMIT", TimeInForce: tc.tif,
					OrigQty: 1, Price: 100, ReduceOnly: tc.reduceOnly, Events: events,
				})
			}

			route := exchangeadapter.Route{
				VenueID: 10, Exchange: domain.ExchangeBinance,
				Environment: domain.EnvironmentDemo, Market: tc.market,
			}
			registry := exchangeadapter.NewRegistry()
			registry.Register(route.Implementation(), exchangebinance.NewFactoryWithEndpoints(
				route, logger.Instance(), exchangebinance.Endpoints{RESTBaseURL: server.URL},
			))
			meta := testOrderMeta(environmentDemo)
			meta.Market, meta.APIKey, meta.APISecret = int32(tc.market), "test-key", "test-secret"
			repo := &stubRepo{}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, executor.NewAdapterRouter(registry), repo)
			if tc.market == domain.MarketSpot {
				svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Demo: true}))
				setTrustedUSDTSpotFacts(svc, "BTCUSDT")
			}

			req := testPlaceOrderRequest()
			req.Market, req.Symbol, req.Side = int32(tc.market), "BTCUSDT", tc.side
			req.OrderType, req.TimeInForce, req.PriceDecimal = "LIMIT", tc.tif, &price
			req.MarkPriceDecimal, req.ReduceOnly = "100", tc.reduceOnly
			req.IntentId, req.SessionId, req.StrategyId = "intent-matrix", "session-matrix", 9
			resp, err := svc.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}

			if len(repo.intents) != 1 || len(repo.attempts) != 1 {
				t.Fatalf("audit counts intents=%d attempts=%d, want 1/1", len(repo.intents), len(repo.attempts))
			}
			intent, attempt := repo.intents[0], repo.attempts[0]
			if intent.IntentID != req.GetIntentId() || intent.SessionID != req.GetSessionId() ||
				attempt.IntentID != intent.IntentID || attempt.SessionID != intent.SessionID ||
				attempt.Symbol != intent.Symbol || attempt.Market != intent.Market {
				t.Fatalf("intent/attempt identity drifted: intent=%+v attempt=%+v", intent, attempt)
			}
			if len(repo.orders) != tc.wantOrders || len(repo.fills) != tc.wantFills || len(repo.events) != tc.wantLifecycle {
				t.Fatalf("lifecycle counts orders=%d fills=%d events=%d, want %d/%d/%d", len(repo.orders), len(repo.fills), len(repo.events), tc.wantOrders, tc.wantFills, tc.wantLifecycle)
			}
			if tc.outcome == rejected {
				if resp.GetAttemptStatus() != attemptStatusFailed || attempt.Status != attemptStatusFailed ||
					resp.GetOrder() != nil || len(resp.GetFillDeltas()) != 0 {
					t.Fatalf("rejected response = %+v, want failed audit without exchange order", resp)
				}
				return
			}
			if (attempt.Status != attemptStatusAccepted && attempt.Status != attemptStatusRecovered) ||
				resp.GetAttemptStatus() != attempt.Status {
				t.Fatalf("attempt status persisted=%q response=%q, want accepted or recovered authority", attempt.Status, resp.GetAttemptStatus())
			}
			if resp.GetOrder() == nil || resp.GetOrder().GetStatus() != tc.wantStatus || resp.GetOrder().GetExecutedQtyDecimal() != tc.wantExecuted {
				t.Fatalf("response order = %+v, want status=%s executed=%s", resp.GetOrder(), tc.wantStatus, tc.wantExecuted)
			}
			order := repo.orders[0]
			if order.Status != tc.wantStatus || order.ExecutedQtyDecimal != tc.wantExecuted ||
				order.AttemptID != attempt.AttemptID || order.IntentID != intent.IntentID ||
				order.OrderID != attempt.OrderID || order.ExchangeOrderID != attempt.ExchangeOrderID {
				t.Fatalf("persisted order = %+v, want linked status=%s executed=%s", order, tc.wantStatus, tc.wantExecuted)
			}
			for _, fill := range repo.fills {
				if fill.OrderID != order.OrderID || fill.AttemptID != attempt.AttemptID ||
					fill.IntentID != intent.IntentID || fill.SessionID != intent.SessionID ||
					fill.Symbol != order.Symbol || fill.Market != order.Market {
					t.Fatalf("fill lifecycle identity drifted: order=%+v fill=%+v", order, fill)
				}
			}
			for _, event := range repo.events {
				if event.OrderID != order.OrderID || event.AttemptID != attempt.AttemptID ||
					event.IntentID != intent.IntentID || event.SessionID != intent.SessionID ||
					event.Market != order.Market || event.FillDelta.Symbol != order.Symbol {
					t.Fatalf("lifecycle event identity drifted: order=%+v event=%+v", order, event)
				}
			}
			if tc.reduceOnly {
				if !repo.intents[0].ReduceOnly || !repo.attempts[0].ReduceOnly || !repo.orders[0].ReduceOnly || repo.orders[0].Side != "SELL" {
					t.Fatalf("persisted reduce-only close intent=%+v attempt=%+v order=%+v", repo.intents[0], repo.attempts[0], repo.orders[0])
				}
			}
		})
	}
}

func setTradingMatrixMockScene(t *testing.T, baseURL string, scene int) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/mock/scene?scene="+strconv.Itoa(scene), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("set mock scene status=%d, want %d", resp.StatusCode, http.StatusAccepted)
	}
}
