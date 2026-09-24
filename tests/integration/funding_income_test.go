//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/income"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

func TestOrderModesUseSharedBinanceScenarioSurface(t *testing.T) {
	credential := fundingIntegrationCredential()
	for _, tc := range []struct {
		name, orderType, timeInForce, wantStatus, wantExecuted string
		postOnly                                               bool
		side, positionSide                                     string
		marginMode                                             domain.MarginMode
		positionMode                                           domain.PositionMode
		scenario                                               mockserver.BinanceScenario
	}{
		{name: "Futures_GTC_full", orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
		{name: "Futures_GTC_partial", orderType: "LIMIT", timeInForce: "GTC", wantStatus: "PARTIALLY_FILLED", wantExecuted: "0.25", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 0.25)},
		{name: "Futures_GTC_no_fill", orderType: "LIMIT", timeInForce: "GTC", wantStatus: "NEW", wantExecuted: "0", scenario: fundingOrderScenario(mockserver.EventAcceptNew, 0)},
		{name: "Futures_IOC_partial_expire", orderType: "LIMIT", timeInForce: "IOC", wantStatus: "EXPIRED", wantExecuted: "0.25", scenario: fundingOrderScenarioSteps(mockserver.BinanceOrderEventStep{Kind: mockserver.EventRESTTradesComplete, Fills: fundingIntegrationFills(0.25)}, mockserver.BinanceOrderEventStep{Kind: mockserver.EventOrderExpired})},
		{name: "Futures_FOK_full", orderType: "LIMIT", timeInForce: "FOK", wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
		{name: "Futures_FOK_reject_without_partial", orderType: "LIMIT", timeInForce: "FOK", wantStatus: "EXPIRED", wantExecuted: "0", scenario: fundingOrderScenario(mockserver.EventOrderExpired, 0)},
		{name: "Futures_GTX_rest", orderType: "LIMIT", timeInForce: "GTC", postOnly: true, wantStatus: "NEW", wantExecuted: "0", scenario: fundingOrderScenario(mockserver.EventAcceptNew, 0)},
		{name: "Futures_GTX_maker_reject", orderType: "LIMIT", timeInForce: "GTC", postOnly: true, wantStatus: "EXPIRED", wantExecuted: "0", scenario: fundingOrderScenario(mockserver.EventOrderExpired, 0)},
		{name: "Futures_Market", orderType: "MARKET", wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
		{name: "Futures_HEDGE_Cross_GTC_LONG_BUY", orderType: "LIMIT", timeInForce: "GTC", side: "BUY", positionSide: "LONG", marginMode: domain.MarginModeCross, positionMode: domain.PositionModeHedge, wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
		{name: "Futures_HEDGE_Cross_IOC_LONG_SELL", orderType: "LIMIT", timeInForce: "IOC", side: "SELL", positionSide: "LONG", marginMode: domain.MarginModeCross, positionMode: domain.PositionModeHedge, wantStatus: "EXPIRED", wantExecuted: "0.25", scenario: fundingOrderScenarioSteps(mockserver.BinanceOrderEventStep{Kind: mockserver.EventRESTTradesComplete, Fills: fundingIntegrationFills(0.25)}, mockserver.BinanceOrderEventStep{Kind: mockserver.EventOrderExpired})},
		{name: "Futures_HEDGE_Isolated_FOK_SHORT_SELL", orderType: "LIMIT", timeInForce: "FOK", side: "SELL", positionSide: "SHORT", marginMode: domain.MarginModeIsolated, positionMode: domain.PositionModeHedge, wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
		{name: "Futures_HEDGE_Isolated_Market_SHORT_BUY", orderType: "MARKET", side: "BUY", positionSide: "SHORT", marginMode: domain.MarginModeIsolated, positionMode: domain.PositionModeHedge, wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			side := tc.side
			if side == "" {
				side = "BUY"
			}
			positionSide := tc.positionSide
			if positionSide == "" {
				positionSide = "BOTH"
			}
			marginMode := tc.marginMode
			if marginMode == 0 {
				marginMode = domain.MarginModeCross
			}
			positionMode := tc.positionMode
			if positionMode == 0 {
				positionMode = domain.PositionModeOneWay
			}
			mock := mockserver.New()
			tc.scenario.Market = domain.MarketPerpetualFutures
			tc.scenario.Side = side
			tc.scenario.PositionSide = positionSide
			mock.EnqueueScenario(tc.scenario)
			server := mock.StartHTTP(t)
			defer server.Close()
			route := adapter.Route{VenueID: 41, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))
			executor, err := registry.OrderExecutor(route)
			if err != nil {
				t.Fatal(err)
			}
			price := "50000"
			request := adapter.OrderRequest{
				UserID: 1, PortfolioID: 2, VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
				Symbol: "BTCUSDT", Side: side, PositionSide: positionSide, MarginMode: marginMode, PositionMode: positionMode,
				OrderType: tc.orderType, TimeInForce: tc.timeInForce, PostOnly: tc.postOnly, QtyDecimal: "1", ClientOrderID: "task14-" + tc.name, Credential: credential,
			}
			if tc.orderType != "MARKET" {
				request.PriceDecimal = &price
			}
			result, err := executor.PlaceOrder(context.Background(), request)
			if err != nil {
				t.Fatalf("PlaceOrder: %v", err)
			}
			if result.Status != tc.wantStatus || result.ExecutedQtyDecimal != tc.wantExecuted {
				t.Fatalf("result = %#v, want status=%s executed=%s", result, tc.wantStatus, tc.wantExecuted)
			}
			if tc.postOnly && result.TimeInForce != "GTX" {
				t.Fatalf("post-only time_in_force = %q, want exchange GTX", result.TimeInForce)
			}
		})
	}

	t.Run("Futures_GTC_cancel", func(t *testing.T) {
		mock := mockserver.New()
		mock.EnqueueScenario(fundingOrderScenario(mockserver.EventAcceptNew, 0))
		server := mock.StartHTTP(t)
		defer server.Close()
		route := adapter.Route{VenueID: 42, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
		registry := adapter.NewRegistry()
		registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))
		executor, _ := registry.OrderExecutor(route)
		price := "50000"
		placed, err := executor.PlaceOrder(context.Background(), adapter.OrderRequest{
			UserID: 1, PortfolioID: 2, VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
			Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", MarginMode: domain.MarginModeCross, PositionMode: domain.PositionModeOneWay,
			OrderType: "LIMIT", TimeInForce: "GTC", QtyDecimal: "1", PriceDecimal: &price, ClientOrderID: "task14-cancel", Credential: credential,
		})
		if err != nil {
			t.Fatal(err)
		}
		canceller, _ := registry.OrderCanceller(route)
		cancelled, err := canceller.CancelOrder(context.Background(), adapter.CancelOrderRequest{
			PortfolioID: 2, VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
			Symbol: "BTCUSDT", ClientOrderID: placed.ClientOrderID, ExchangeOrderID: placed.ExchangeOrderID, Credential: credential,
		})
		if err != nil || cancelled.Status != "CANCELED" {
			t.Fatalf("cancelled=%#v err=%v", cancelled, err)
		}
	})

	for _, tc := range []struct {
		name, tif, wantStatus, wantExecuted string
		scenario                            mockserver.BinanceScenario
	}{
		{name: "Spot_GTC_full", tif: "GTC", wantStatus: "FILLED", wantExecuted: "1", scenario: fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)},
		{name: "Spot_IOC_partial", tif: "IOC", wantStatus: "EXPIRED", wantExecuted: "0.25", scenario: fundingOrderScenarioSteps(mockserver.BinanceOrderEventStep{Kind: mockserver.EventRESTTradesComplete, Fills: fundingIntegrationFills(0.25)}, mockserver.BinanceOrderEventStep{Kind: mockserver.EventOrderExpired})},
		{name: "Spot_FOK_reject", tif: "FOK", wantStatus: "EXPIRED", wantExecuted: "0", scenario: fundingOrderScenario(mockserver.EventOrderExpired, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockserver.New()
			tc.scenario.Market = domain.MarketSpot
			mock.EnqueueScenario(tc.scenario)
			server := mock.StartHTTP(t)
			defer server.Close()
			route := adapter.Route{VenueID: 43, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}))
			executor, _ := registry.OrderExecutor(route)
			price := "50000"
			result, err := executor.PlaceOrder(context.Background(), adapter.OrderRequest{
				UserID: 1, PortfolioID: 2, VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
				Symbol: "BTCUSDT", Side: "BUY", OrderType: "LIMIT", TimeInForce: tc.tif, QtyDecimal: "1", PriceDecimal: &price,
				ClientOrderID: "task14-" + tc.name, Credential: credential,
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != tc.wantStatus || result.ExecutedQtyDecimal != tc.wantExecuted {
				t.Fatalf("Spot result = %#v", result)
			}
			if _, err := registry.IncomeHistoryReader(route); !errors.Is(err, adapter.ErrCapabilityUnsupported) {
				t.Fatalf("Spot Income capability error = %v", err)
			}
			if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 0 {
				t.Fatalf("Spot queried Funding Income %d times", got)
			}
		})
	}
}

func TestSpotOrderModesCrossActualUserDataWalletRepairBoundaryWithoutFunding(t *testing.T) {
	for _, tc := range []struct {
		name, timeInForce, status, executionType, executed, tradeID string
	}{
		{name: "GTC full", timeInForce: "GTC", status: "FILLED", executionType: "TRADE", executed: "1", tradeID: "9401"},
		{name: "IOC partial expire", timeInForce: "IOC", status: "EXPIRED", executionType: "TRADE", executed: "0.25", tradeID: "9402"},
		{name: "FOK reject no fill", timeInForce: "FOK", status: "EXPIRED", executionType: "EXPIRED", executed: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := adapter.Route{VenueID: 111, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
			clientOrderID := "task14-spot-" + strings.ReplaceAll(tc.name, " ", "-")
			order := lifecycle.OpenOrder{
				SessionID: "task14-spot-session", PortfolioID: 112, VenueID: route.VenueID, UserID: 113,
				Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
				Side: "BUY", OrderID: "local-spot-order", ClientOrderID: clientOrderID, Symbol: "BTCUSDT", OrigQtyDecimal: "1",
			}
			mock := mockserver.New()
			scenario := fundingOrderScenario(mockserver.EventOrderExpired, 0)
			if tc.executed == "1" {
				scenario = fundingOrderScenario(mockserver.EventRESTTradesComplete, 1)
			} else if tc.executed == "0.25" {
				scenario = fundingOrderScenarioSteps(
					mockserver.BinanceOrderEventStep{Kind: mockserver.EventRESTTradesComplete, Fills: fundingIntegrationFills(0.25)},
					mockserver.BinanceOrderEventStep{Kind: mockserver.EventOrderExpired},
				)
			}
			scenario.Market = domain.MarketSpot
			mock.EnqueueScenario(scenario)
			server := mock.StartHTTP(t)
			defer server.Close()
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{
				RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http") + "/ws-api/v3",
			}))
			store := &spotIntegrationStreamStore{order: order, saved: make(chan lifecycle.Event, 2)}
			repairs := &spotIntegrationRepairBoundary{reconnected: make(chan orderexecutor.SpotReconnectRepairRequest, 1), repaired: make(chan orderexecutor.SpotOrderEventRepairRequest, 1)}
			fundingHandler := &forbiddenSpotFundingHandler{called: make(chan struct{}, 1)}
			manager := orderexecutor.NewUserDataStreamManager(
				registry,
				fundingIntegrationMetaGetter{meta: portfoliometa.Meta{
					PortfolioID: order.PortfolioID, VenueID: route.VenueID, UserID: order.UserID,
					Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
					APIKey: "key", APISecret: "secret",
				}},
				store,
				orderexecutor.UserDataStreamManagerConfig{
					SpotReconnectRepairer: repairs, SpotOrderEventRepairer: repairs, FundingAccount: fundingHandler,
				},
			)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started, err := manager.SyncOnce(ctx)
			if err != nil || started != 1 {
				t.Fatalf("start actual Spot stream: started=%d err=%v", started, err)
			}
			waitForIntegrationCondition(t, time.Second, "Spot WebSocket API subscriber", func() bool { return mock.SubscriberCount() == 1 })
			select {
			case <-repairs.reconnected:
			case <-time.After(time.Second):
				t.Fatal("Spot stream did not cross reconnect wallet-repair boundary before ready")
			}

			exec, err := registry.OrderExecutor(route)
			if err != nil {
				t.Fatal(err)
			}
			price := "50000"
			result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
				UserID: order.UserID, PortfolioID: order.PortfolioID, VenueID: route.VenueID,
				Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
				Symbol: "BTCUSDT", Side: "BUY", OrderType: "LIMIT", TimeInForce: tc.timeInForce,
				QtyDecimal: "1", PriceDecimal: &price, ClientOrderID: clientOrderID, Credential: fundingIntegrationCredential(),
			})
			if err != nil || result.Status != tc.status || result.ExecutedQtyDecimal != tc.executed {
				t.Fatalf("Spot scenario result = %+v err=%v", result, err)
			}
			store.SetExchangeOrderID(result.ExchangeOrderID)
			lastPrice, lastQuote, cumulativeQuote, fee, feeAsset := "0", "0", "0", "0", ""
			if tc.executed != "0" {
				lastPrice = "50000"
				lastQuote = map[string]string{"1": "50000", "0.25": "12500"}[tc.executed]
				cumulativeQuote = lastQuote
				fee = map[string]string{"1": "20", "0.25": "5"}[tc.executed]
				feeAsset = "USDT"
			}
			mock.EmitSpotOrderEvent(mockserver.BinanceOrderEvent{
				EventTime: time.Now().UTC(), Symbol: "BTCUSDT", ClientOrderID: clientOrderID,
				ExchangeOrderID: result.ExchangeOrderID, ExchangeTradeID: tc.tradeID,
				Side: "BUY", OrderType: "LIMIT", TimeInForce: tc.timeInForce, ExecutionType: tc.executionType, OrderStatus: tc.status,
				OrigQtyDecimal: "1", PriceDecimal: "50000", LastFilledQtyDecimal: tc.executed, LastFilledPriceDecimal: lastPrice,
				LastQuoteQtyDecimal: lastQuote, AccumulatedFilledQtyDecimal: tc.executed, CumulativeQuoteQtyDecimal: cumulativeQuote,
				FeeDecimal: fee, FeeAsset: feeAsset,
			})
			select {
			case saved := <-store.saved:
				if saved.Market != int32(domain.MarketSpot) || saved.OrderStatus != tc.status || saved.FillDelta.QtyDecimal != func() string {
					if tc.executed == "0" {
						return ""
					}
					return tc.executed
				}() {
					t.Fatalf("saved Spot lifecycle = %+v", saved)
				}
			case <-time.After(time.Second):
				t.Fatal("actual Spot parser/manager did not persist lifecycle event")
			}
			select {
			case repair := <-repairs.repaired:
				if repair.PortfolioID != order.PortfolioID || repair.VenueID != route.VenueID || repair.SessionID != order.SessionID || repair.Market != domain.MarketSpot {
					t.Fatalf("Spot wallet-repair boundary = %+v", repair)
				}
			case <-time.After(time.Second):
				t.Fatal("actual Spot order event did not cross wallet-repair boundary")
			}
			select {
			case <-fundingHandler.called:
				t.Fatal("Spot user-data event entered Funding application")
			default:
			}
			if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 0 {
				t.Fatalf("Spot user-data flow emitted %d Funding Income requests", got)
			}
		})
	}
}

func TestFundingIncomeReconciliationMatrix(t *testing.T) {
	for _, tc := range []struct {
		name         string
		positionMode domain.PositionMode
		marginMode   domain.MarginMode
		mode, margin string
		positions    []domain.FuturesPosition
		fills        []lifecycle.Event
		amounts      map[string]string
	}{
		{
			name: "ONE_WAY_Cross", positionMode: domain.PositionModeOneWay, marginMode: domain.MarginModeCross, mode: "ONE_WAY", margin: "cross",
			positions: fundingZeroPositions("cross", false), fills: fundingOneWayFills(),
			amounts: map[string]string{"BTCUSDT": "-1.250000000000000001", "ETHUSDT": "0.6", "ZECUSDT": "-0.0075"},
		},
		{
			name: "HEDGE_Cross", positionMode: domain.PositionModeHedge, marginMode: domain.MarginModeCross, mode: "HEDGE", margin: "cross",
			positions: fundingZeroPositions("cross", true), fills: fundingHedgeFills(),
			amounts: map[string]string{"BTCUSDT": "-1.50000001", "ETHUSDT": "-0.3", "ZECUSDT": "0.01"},
		},
		{
			name: "HEDGE_Isolated", positionMode: domain.PositionModeHedge, marginMode: domain.MarginModeIsolated, mode: "HEDGE", margin: "isolated",
			positions: fundingZeroPositions("isolated", true), fills: fundingHedgeFills(),
			amounts: map[string]string{"BTCUSDT": "-1.50000001", "ETHUSDT": "-0.3", "ZECUSDT": "0.01"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.UnixMilli(1710000000000).UTC()
			mock := mockserver.New()
			rows := fundingIncomeRows(at, tc.amounts)
			mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Rows: rows[:2]})
			mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Delay: 10 * time.Millisecond, Rows: rows[2:]})
			// Keep the real Binance FundingFactReader in this wallet-application
			// test. Only exchange HTTP responses are simulated.
			facts := fundingFactMap(at)
			mux := http.NewServeMux()
			mux.Handle("/", mock.Handler())
			mux.HandleFunc("/fapi/v1/fundingRate", func(w http.ResponseWriter, req *http.Request) {
				fact, ok := facts[req.URL.Query().Get("symbol")]
				if !ok || req.URL.Query().Get("startTime") != "1710000000000" || req.URL.Query().Get("limit") != "2" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"symbol": fact.Symbol, "fundingTime": fact.FundingTime.UnixMilli(),
					"fundingRate": fact.FundingRateDecimal, "markPrice": fact.MarkPriceDecimal,
				}})
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			route := adapter.Route{VenueID: 50, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			implementation := route
			implementation.VenueID = 0
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), binance.NewFactoryWithEndpoints(implementation, nil, binance.Endpoints{RESTBaseURL: server.URL}))
			t.Cleanup(func() { _ = registry.Close() })
			repo := newFundingIntegrationRepo(income.SessionVenue{
				SessionID: "task14-session", VenueID: route.VenueID, PortfolioID: 60, UserID: 70,
				Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
				MarginMode: int16(tc.marginMode), PositionMode: int16(tc.positionMode), StartedAt: at.Add(-time.Hour),
			})
			projector := income.NewPositionProjector()
			if err := projector.Recover(context.Background(), income.ProjectionSeed{
				SessionID: repo.owner.SessionID, VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour),
				PositionMode: tc.mode, MarginMode: tc.margin, Positions: tc.positions, Fills: tc.fills,
			}); err != nil {
				t.Fatal(err)
			}
			coordinator := income.NewCoordinator(registry, repo, projector, income.CoordinatorConfig{})
			poller := income.NewPoller(registry, nil, integrationCredentialProvider{}, coordinator, income.NewWeightedLimiter(30), income.PollerConfig{
				Overlap: 24 * time.Hour, PageLimit: 2, RequestWeight: 30, Now: func() time.Time { return at.Add(time.Minute) },
			})
			candidate := income.ReconciliationCandidate{SessionID: repo.owner.SessionID, PortfolioID: 60, UserID: 70, Route: route, MarginMode: int16(tc.marginMode), PositionMode: int16(tc.positionMode), StartedAt: at.Add(-time.Hour)}
			if err := poller.PollNow(context.Background(), candidate); err != nil {
				t.Fatalf("PollNow: %v", err)
			}
			if repo.applyCount != 3 || len(repo.entries) != 3 {
				t.Fatalf("wallet effects=%d entries=%d, want one per independent symbol", repo.applyCount, len(repo.entries))
			}
			for symbol, actual := range tc.amounts {
				entry := repo.entryForSymbol(symbol)
				if entry.AppliedAmountDecimal != actual || entry.ExchangeAmountDecimal == nil || *entry.ExchangeAmountDecimal != actual {
					t.Fatalf("%s entry = %#v", symbol, entry)
				}
				assertExactFundingApplication(t, tc.mode, tc.margin, symbol, actual, entry, repo.requestForSymbol(symbol))
			}

			mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Rows: rows})
			if err := poller.PollNow(context.Background(), candidate); err != nil {
				t.Fatal(err)
			}
			if repo.applyCount != 3 {
				t.Fatalf("duplicate REST changed wallet %d times", repo.applyCount)
			}
		})
	}
}

func TestFundingIncomePushRESTReplayAndFailureMatrix(t *testing.T) {
	at := time.UnixMilli(1710000000000).UTC()
	route := adapter.Route{VenueID: 80, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	mock := mockserver.New()
	for _, page := range []mockserver.BinanceIncomePage{
		{Status: http.StatusTooManyRequests, RetryAfter: "1"}, {Status: http.StatusServiceUnavailable}, {},
		{Delay: 10 * time.Millisecond, Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.25", Asset: "USDT", Time: at, TranID: "9201"}}},
		{Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.25", Asset: "USDT", Time: at, TranID: "9201"}}},
	} {
		mock.EnqueueIncomePage(page)
	}
	server := mock.StartHTTP(t)
	defer server.Close()
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), &fundingIntegrationFactory{
		Factory: binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}),
		facts:   integrationFactReader{facts: fundingFactMap(at)},
	})
	repo := newFundingIntegrationRepo(income.SessionVenue{
		SessionID: "task14-failure-session", VenueID: route.VenueID, PortfolioID: 81, UserID: 82,
		Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
		MarginMode: int16(domain.MarginModeCross), PositionMode: int16(domain.PositionModeOneWay), StartedAt: at.Add(-time.Hour),
	})
	projector := income.NewPositionProjector()
	if err := projector.Recover(context.Background(), income.ProjectionSeed{
		SessionID: repo.owner.SessionID, VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour), PositionMode: "ONE_WAY", MarginMode: "cross",
		Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "0.25"}},
	}); err != nil {
		t.Fatal(err)
	}
	coordinator := income.NewCoordinator(registry, repo, projector, income.CoordinatorConfig{})
	event := adapter.UserDataEvent{Kind: adapter.UserDataEventAccountUpdate, EventTime: at, TransactionTime: at, Account: &adapter.UserDataAccountEvent{
		Reason: "funding_fee", Positions: []adapter.AccountPositionChange{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "0.25"}},
	}}
	for i := 0; i < 2; i++ {
		if err := coordinator.HandleAccountEvent(context.Background(), income.ReconciliationRoute{Route: route}, event); err != nil {
			t.Fatal(err)
		}
	}
	if repo.applyCount != 0 || len(repo.entries) != 1 || repo.entryForSymbol("BTCUSDT").Status != income.EntryPendingActual {
		t.Fatalf("duplicate push pending state entries=%d applies=%d", len(repo.entries), repo.applyCount)
	}

	poller := income.NewPoller(registry, nil, integrationCredentialProvider{}, coordinator, income.NewWeightedLimiter(30), income.PollerConfig{
		Overlap: 24 * time.Hour, PageLimit: 1000, RequestWeight: 30, Now: func() time.Time { return at.Add(time.Minute) },
	})
	candidate := income.ReconciliationCandidate{SessionID: repo.owner.SessionID, PortfolioID: 81, UserID: 82, Route: route, StartedAt: at.Add(-time.Hour), PendingCount: 1}
	for _, wantStatus := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		err := poller.PollNow(context.Background(), candidate)
		var typed adapter.Error
		if !errors.As(err, &typed) || typed.HTTPStatus != wantStatus || !typed.Retryable || repo.applyCount != 0 {
			t.Fatalf("retryable status %d error=%#v applies=%d", wantStatus, err, repo.applyCount)
		}
	}
	if err := poller.PollNow(context.Background(), candidate); err != nil {
		t.Fatal(err)
	}
	if repo.applyCount != 0 {
		t.Fatalf("missing Income applied wallet %d times", repo.applyCount)
	}
	if err := poller.PollNow(context.Background(), candidate); err != nil {
		t.Fatal(err)
	}
	if repo.applyCount != 1 || repo.entryForSymbol("BTCUSDT").Status != income.EntryConfirmed {
		t.Fatalf("delayed REST confirmation entries=%#v applies=%d", repo.entries, repo.applyCount)
	}
	if err := poller.PollNow(context.Background(), candidate); err != nil {
		t.Fatal(err)
	}
	if repo.applyCount != 1 {
		t.Fatalf("reconnect/duplicate replay changed wallet %d times", repo.applyCount)
	}
}

func TestFundingIncomeUsesOccurrenceTimePositionForLiquidationAndADL(t *testing.T) {
	for _, forcedClose := range []string{"liquidation", "ADL"} {
		t.Run(forcedClose, func(t *testing.T) {
			at := time.UnixMilli(1710000000000).UTC()
			route := adapter.Route{VenueID: 91, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), &fundingIntegrationFactory{
				Factory: binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: "http://127.0.0.1"}),
				facts:   integrationFactReader{facts: fundingFactMap(at)},
			})
			repo := newFundingIntegrationRepo(income.SessionVenue{
				SessionID: "task14-forced-" + forcedClose, VenueID: route.VenueID, PortfolioID: 92, UserID: 93,
				Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
				MarginMode: int16(domain.MarginModeCross), PositionMode: int16(domain.PositionModeOneWay), StartedAt: at.Add(-time.Hour),
			})
			forced := fundingFill("BTCUSDT", "SELL", 0, "0.4", "forced-"+forcedClose)
			forced.EventType = "liquidation" // Binance liquidation and ADL share the canonical forced-close lifecycle type.
			forced.OccurredAt = at.Add(-time.Second)
			forced.FillDelta.TradeTime = forced.OccurredAt
			later := fundingFill("BTCUSDT", "SELL", 0, "0.6", "later-"+forcedClose)
			later.OccurredAt = at.Add(time.Second)
			later.FillDelta.TradeTime = later.OccurredAt
			projector := income.NewPositionProjector()
			if err := projector.Recover(context.Background(), income.ProjectionSeed{
				SessionID: repo.owner.SessionID, VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour), PositionMode: "ONE_WAY", MarginMode: "cross",
				Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1", Leverage: 125}},
				Fills:     []lifecycle.Event{forced, later},
			}); err != nil {
				t.Fatal(err)
			}
			coordinator := income.NewCoordinator(registry, repo, projector, income.CoordinatorConfig{})
			entry, outcome, err := coordinator.ConfirmIncome(context.Background(), income.ReconciliationRoute{Route: route}, adapter.IncomeRecord{
				IncomeType: "FUNDING_FEE", ExternalTransactionID: "forced-income-" + forcedClose,
				Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-3.1", OccurredAt: at, RawPayload: json.RawMessage(`{"forced":true}`),
			})
			if err != nil {
				t.Fatal(err)
			}
			if !outcome.Applied || entry.CalculatedAmountDecimal != "-3" || entry.AppliedAmountDecimal != "-3.1" || entry.ReconciliationDeltaDecimal != "-0.1" {
				t.Fatalf("occurrence-time settlement = entry:%+v outcome:%+v, want qty 0.6 before later fill", entry, outcome)
			}
			request := repo.requestForSymbol("BTCUSDT")
			if len(request.WalletLegs) != 1 || request.WalletLegs[0] != (income.WalletApplicationLeg{
				Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", AmountDecimal: "-3.1",
			}) {
				t.Fatalf("forced-close wallet legs = %+v", request.WalletLegs)
			}
			var details []fundingDetailAssertion
			if err := json.Unmarshal(entry.CalculationDetails, &details); err != nil {
				t.Fatal(err)
			}
			if len(details) != 1 || details[0].SignedQtyDecimal != "0.6" || details[0].CalculatedAmountDecimal != "-3" || details[0].AppliedAmountDecimal != "-3.1" {
				t.Fatalf("forced-close calculation details = %+v", details)
			}
		})
	}
}

func TestFundingIncomeActualUserStreamTriggersScheduledPollAndReconnectReplay(t *testing.T) {
	at := time.UnixMilli(1710000000000).UTC()
	route := adapter.Route{VenueID: 101, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	candidate := income.ReconciliationCandidate{
		SessionID: "task14-user-stream", PortfolioID: 102, UserID: 103, Route: route,
		MarginMode: int16(domain.MarginModeCross), PositionMode: int16(domain.PositionModeOneWay), StartedAt: at.Add(-time.Hour),
	}
	mock := mockserver.New()
	mock.EnqueueScenario(mockserver.BinanceScenario{
		Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", OrigQty: 1, Price: 50000,
		Events: []mockserver.BinanceOrderEventStep{{Kind: mockserver.EventRESTTradesComplete, Fills: fundingIntegrationFills(0.25)}},
		FundingAccountUpdates: []mockserver.BinanceAccountUpdateStep{{Replay: true, BindOrderPosition: true, Event: mockserver.BinanceAccountUpdate{
			EventTime: at, TransactionTime: at, Reason: "FUNDING_FEE",
			Balances: []mockserver.BinanceAccountBalance{{Asset: "USDT", WalletBalance: "998.749999999999999999", CrossWalletBalance: "998.749999999999999999", BalanceChange: "-1.250000000000000001"}},
			Positions: []mockserver.BinanceAccountPosition{{
				Symbol: "BTCUSDT", PositionAmount: "999", EntryPrice: "50000", BreakEvenPrice: "50000",
				AccumulatedRealizedPnl: "0", UnrealizedPnl: "0", MarginType: "cross", IsolatedWallet: "0", PositionSide: "BOTH",
			}},
		}}},
		FundingIncomePages: []mockserver.BinanceIncomePage{
			{Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.250000000000000001", Asset: "USDT", Time: at, TranID: "9301"}}},
			{Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.250000000000000001", Asset: "USDT", Time: at, TranID: "9301"}}},
			{Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.250000000000000001", Asset: "USDT", Time: at, TranID: "9301"}}},
		},
	})
	// The initial reconnect refresh consumes this empty authoritative page and
	// establishes a long healthy next_due before any order/account trigger exists.
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{})
	server := mock.StartHTTP(t)
	defer server.Close()

	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), &fundingIntegrationFactory{
		Factory: binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{
			RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http"),
		}),
		facts: integrationFactReader{facts: fundingFactMap(at)},
	})
	repo := newFundingIntegrationRepo(income.SessionVenue{
		SessionID: candidate.SessionID, VenueID: route.VenueID, PortfolioID: candidate.PortfolioID, UserID: candidate.UserID,
		Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
		MarginMode: candidate.MarginMode, PositionMode: candidate.PositionMode, StartedAt: candidate.StartedAt,
	})
	projector := income.NewPositionProjector()
	seed := income.ProjectionSeed{
		SessionID: candidate.SessionID, VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour), PositionMode: "ONE_WAY", MarginMode: "cross",
		Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "0", Leverage: 125}},
	}
	source := &mutableFundingIntegrationSource{candidates: []income.ReconciliationCandidate{candidate}}
	settlementTriggers := make(chan string, 4)
	var poller *income.Poller
	coordinator := income.NewCoordinator(registry, repo, projector, income.CoordinatorConfig{Trigger: func(gotRoute adapter.Route, sessionID, settlementKey string) {
		settlementTriggers <- settlementKey
		poller.TriggerSettlement(gotRoute, sessionID, settlementKey)
	}})
	poller = income.NewPoller(registry, source, integrationCredentialProvider{}, coordinator, income.NewWeightedLimiter(30), income.PollerConfig{
		Overlap: 24 * time.Hour, HealthyInterval: 24 * time.Hour, PageLimit: 1000, RequestWeight: 30,
		Now: func() time.Time { return at.Add(time.Minute) },
	})
	recoveryCalls := make(chan income.ReconciliationCandidate, 4)
	fundingErrors := make(chan error, 4)
	parsedAccountEvents := make(chan adapter.UserDataEvent, 4)
	replayGate := newFundingIntegrationAccountGate()
	manager := orderexecutor.NewUserDataStreamManager(
		registry,
		fundingIntegrationMetaGetter{meta: portfoliometa.Meta{
			PortfolioID: candidate.PortfolioID, VenueID: route.VenueID, UserID: candidate.UserID,
			Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
			MarginMode: "cross", PositionMode: "one_way", APIKey: "key", APISecret: "secret",
		}},
		&fundingIntegrationStreamStore{},
		orderexecutor.UserDataStreamManagerConfig{
			FundingCandidates: source, FundingAccount: &observingFundingIntegrationHandler{delegate: coordinator, called: parsedAccountEvents, beforeDelegate: replayGate},
			FundingRecovery:  fundingIntegrationProjectionRecovery{projector: projector, seed: seed, called: recoveryCalls},
			FundingReconnect: poller.Trigger,
			FundingError: func(_ adapter.Route, err error) {
				fundingErrors <- err
			},
		},
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, err := manager.SyncOnce(ctx)
	if err != nil || started != 1 {
		t.Fatalf("start actual Funding stream: started=%d err=%v", started, err)
	}
	waitForIntegrationCondition(t, time.Second, "initial Binance user-data subscriber", func() bool { return mock.SubscriberCount() == 1 })
	select {
	case <-recoveryCalls:
	case <-time.After(time.Second):
		t.Fatal("actual user-data stream did not recover projection before delivery")
	}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatalf("baseline Funding Tick: %v", err)
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 1 {
		t.Fatalf("baseline Funding Income GETs = %d, want 1", got)
	}
	if nextDue := poller.NextDue(candidate); !nextDue.After(at.Add(time.Minute)) {
		t.Fatalf("baseline next_due = %v, want a long healthy future due time", nextDue)
	}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatalf("non-due baseline Funding Tick: %v", err)
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 1 {
		t.Fatalf("non-due baseline unexpectedly polled Funding Income: GETs=%d", got)
	}

	orderExecutor, err := registry.OrderExecutor(route)
	if err != nil {
		t.Fatal(err)
	}
	price := "50000"
	result, err := orderExecutor.PlaceOrder(context.Background(), adapter.OrderRequest{
		UserID: candidate.UserID, PortfolioID: candidate.PortfolioID, VenueID: route.VenueID,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", MarginMode: domain.MarginModeCross, PositionMode: domain.PositionModeOneWay,
		OrderType: "LIMIT", TimeInForce: "IOC", QtyDecimal: "1", PriceDecimal: &price, ClientOrderID: "task14-stream-order", Credential: fundingIntegrationCredential(),
	})
	if err != nil || result.ExecutedQtyDecimal != "0.25" {
		t.Fatalf("scenario order = %+v err=%v", result, err)
	}
	select {
	case event := <-parsedAccountEvents:
		if event.Account == nil {
			t.Fatal("parsed Account Update lost account payload")
		}
	case <-time.After(time.Second):
		t.Fatal("actual Binance parser did not deliver scenario Account Update through UserDataStreamManager")
	}
	select {
	case settlementKey := <-settlementTriggers:
		if settlementKey == "" {
			t.Fatal("Coordinator emitted empty scheduled settlement key")
		}
	case fundingErr := <-fundingErrors:
		t.Fatalf("actual Binance parser/manager Account Update failed in Coordinator: %v", fundingErr)
	case <-time.After(time.Second):
		t.Fatal("actual Binance parser/manager Account Update did not trigger Coordinator scheduling")
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 1 {
		t.Fatalf("ACCOUNT_UPDATE trigger performed an eager Income GET: got=%d, want baseline 1 before Tick", got)
	}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatalf("scheduled Funding Tick: %v", err)
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 2 {
		t.Fatalf("ACCOUNT_UPDATE-triggered Tick Income GETs = %d, want exact increment 1->2", got)
	}
	if repo.applyCount != 1 {
		t.Fatalf("scheduled Funding wallet applies = %d, want 1 (Income GETs=%d entries=%+v requests=%+v)", repo.applyCount,
			mock.Count(http.MethodGet, "/fapi/v1/income"), repo.entries, repo.requests)
	}
	entry := repo.entryForSymbol("BTCUSDT")
	assertExactFundingApplication(t, "ONE_WAY", "cross", "BTCUSDT", "-1.250000000000000001", entry, repo.requestForSymbol("BTCUSDT"))
	var details []fundingDetailAssertion
	if err := json.Unmarshal(entry.CalculationDetails, &details); err != nil {
		t.Fatal(err)
	}
	if len(details) != 1 || details[0].SignedQtyDecimal != result.ExecutedQtyDecimal {
		t.Fatalf("projected qty = %+v, want actual order executed qty %s", details, result.ExecutedQtyDecimal)
	}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatalf("post-settlement non-due Funding Tick: %v", err)
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 2 {
		t.Fatalf("post-settlement non-due Tick unexpectedly polled: GETs=%d", got)
	}

	source.Set(nil)
	if _, err := manager.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	waitForIntegrationCondition(t, time.Second, "Funding user-data disconnect", func() bool {
		if mock.SubscriberCount() == 0 {
			return true
		}
		// The mock server detects the peer close on its next write, matching a real
		// socket that becomes observable as disconnected on I/O.
		mock.EmitFuturesAccountUpdate(mockserver.BinanceAccountUpdate{EventTime: at, TransactionTime: at, Reason: "ORDER"})
		return false
	})
	replayGate.Arm()
	source.Set([]income.ReconciliationCandidate{candidate})
	started, err = manager.SyncOnce(ctx)
	if err != nil || started != 1 {
		t.Fatalf("restart actual Funding stream: started=%d err=%v", started, err)
	}
	waitForIntegrationCondition(t, time.Second, "reconnected Binance user-data subscriber", func() bool { return mock.SubscriberCount() == 1 })
	select {
	case <-recoveryCalls:
	case <-time.After(time.Second):
		t.Fatal("reconnected stream did not rerun projection recovery")
	}
	select {
	case event := <-replayGate.entered:
		if event.Account == nil || !strings.EqualFold(event.Account.Reason, "funding_fee") {
			t.Fatalf("gated replay Account Update = %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("replayed raw Binance Account Update did not reach the pre-Coordinator gate")
	}
	select {
	case settlementKey := <-settlementTriggers:
		t.Fatalf("replayed Account Update delegated before release: settlement_key=%q", settlementKey)
	default:
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 2 {
		t.Fatalf("reconnect trigger performed an eager Income GET: got=%d, want 2 before Tick", got)
	}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatalf("FundingReconnect-only scheduled Tick: %v", err)
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 3 {
		t.Fatalf("FundingReconnect-only Tick Income GETs = %d, want exact increment 2->3", got)
	}
	if repo.applyCount != 1 || len(repo.entries) != 1 {
		t.Fatalf("FundingReconnect duplicate REST changed wallet: applies=%d entries=%d", repo.applyCount, len(repo.entries))
	}
	replayGate.Release()
	select {
	case settlementKey := <-settlementTriggers:
		if settlementKey == "" {
			t.Fatal("released replay Account Update emitted empty settlement key")
		}
	case fundingErr := <-fundingErrors:
		t.Fatalf("released replay Account Update failed in Coordinator: %v", fundingErr)
	case <-time.After(time.Second):
		t.Fatal("released replay Account Update did not trigger Coordinator scheduling")
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 3 {
		t.Fatalf("released TriggerSettlement performed an eager Income GET: got=%d, want 3 before Tick", got)
	}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatalf("released TriggerSettlement-only Tick: %v", err)
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 4 {
		t.Fatalf("TriggerSettlement-only Tick Income GETs = %d, want exact increment 3->4", got)
	}
	if repo.applyCount != 1 || len(repo.entries) != 1 {
		t.Fatalf("released replay changed wallet: applies=%d entries=%d", repo.applyCount, len(repo.entries))
	}
}

type fundingIntegrationFactory struct {
	*binance.Factory
	facts adapter.FundingFactReader
}

func (f *fundingIntegrationFactory) FundingFactReader() (adapter.FundingFactReader, error) {
	return f.facts, nil
}

type integrationFactReader struct {
	facts map[string]adapter.FundingFact
}

func (r integrationFactReader) ReadFundingFact(_ context.Context, request adapter.FundingFactRequest) (adapter.FundingFact, error) {
	fact, ok := r.facts[request.Symbol]
	if !ok || !fact.FundingTime.Equal(request.FundingTime) {
		return adapter.FundingFact{}, errors.New("Funding fact not found")
	}
	return fact, nil
}

type integrationCredentialProvider struct{}

func (integrationCredentialProvider) FundingCredential(context.Context, income.ReconciliationCandidate) (adapter.ParsedCredential, error) {
	return fundingIntegrationCredential(), nil
}

type mutableFundingIntegrationSource struct {
	mu         sync.Mutex
	candidates []income.ReconciliationCandidate
}

func (s *mutableFundingIntegrationSource) ListFundingReconciliationCandidates(context.Context, time.Time, time.Duration) ([]income.ReconciliationCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]income.ReconciliationCandidate(nil), s.candidates...), nil
}

func (s *mutableFundingIntegrationSource) Set(candidates []income.ReconciliationCandidate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.candidates = append([]income.ReconciliationCandidate(nil), candidates...)
}

type fundingIntegrationMetaGetter struct{ meta portfoliometa.Meta }

func (g fundingIntegrationMetaGetter) GetForVenue(context.Context, int64, int64, int32, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, nil
}

type fundingIntegrationProjectionRecovery struct {
	projector *income.PositionProjector
	seed      income.ProjectionSeed
	called    chan income.ReconciliationCandidate
}

type observingFundingIntegrationHandler struct {
	delegate interface {
		HandleAccountEvent(context.Context, income.ReconciliationRoute, adapter.UserDataEvent) error
	}
	called         chan adapter.UserDataEvent
	beforeDelegate *fundingIntegrationAccountGate
}

func (h *observingFundingIntegrationHandler) HandleAccountEvent(ctx context.Context, route income.ReconciliationRoute, event adapter.UserDataEvent) error {
	select {
	case h.called <- event:
	default:
	}
	if h.beforeDelegate != nil {
		if err := h.beforeDelegate.BeforeDelegate(ctx, event); err != nil {
			return err
		}
	}
	return h.delegate.HandleAccountEvent(ctx, route, event)
}

type fundingIntegrationAccountGate struct {
	mu      sync.Mutex
	release chan struct{}
	entered chan adapter.UserDataEvent
}

func newFundingIntegrationAccountGate() *fundingIntegrationAccountGate {
	return &fundingIntegrationAccountGate{entered: make(chan adapter.UserDataEvent, 1)}
}

func (g *fundingIntegrationAccountGate) Arm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.release = make(chan struct{})
}

func (g *fundingIntegrationAccountGate) BeforeDelegate(ctx context.Context, event adapter.UserDataEvent) error {
	g.mu.Lock()
	release := g.release
	g.mu.Unlock()
	if release == nil {
		return nil
	}
	select {
	case g.entered <- event:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *fundingIntegrationAccountGate) Release() {
	g.mu.Lock()
	release := g.release
	g.release = nil
	g.mu.Unlock()
	if release != nil {
		close(release)
	}
}

func (r fundingIntegrationProjectionRecovery) RecoverFundingProjection(ctx context.Context, candidate income.ReconciliationCandidate) error {
	if err := r.projector.Recover(ctx, r.seed); err != nil {
		return err
	}
	select {
	case r.called <- candidate:
	default:
	}
	return nil
}

type fundingIntegrationStreamStore struct{}

func (*fundingIntegrationStreamStore) ListOpenOrders(context.Context, int) ([]lifecycle.OpenOrder, error) {
	return nil, nil
}

func (*fundingIntegrationStreamStore) ListOpenOrdersForRoute(context.Context, int64, int64, int32, int32, int32) ([]lifecycle.OpenOrder, error) {
	return nil, nil
}

func (*fundingIntegrationStreamStore) ResolveOpenOrderByExchangeRef(context.Context, int64, int32, int32, string, string, string) (lifecycle.OpenOrder, error) {
	return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
}

func (*fundingIntegrationStreamStore) SaveLifecycleEvent(_ context.Context, event lifecycle.Event) (lifecycle.Event, error) {
	return event, nil
}

func (*fundingIntegrationStreamStore) SaveRecoverySignal(context.Context, lifecycle.RecoverySignal) error {
	return nil
}

func (*fundingIntegrationStreamStore) ListPendingRecoverySignals(context.Context, string) ([]lifecycle.RecoverySignal, error) {
	return nil, nil
}

func (*fundingIntegrationStreamStore) MarkRecoveryResolved(context.Context, string, lifecycle.OrderState, time.Time) error {
	return nil
}

type spotIntegrationStreamStore struct {
	mu    sync.Mutex
	order lifecycle.OpenOrder
	saved chan lifecycle.Event
}

func (s *spotIntegrationStreamStore) SetExchangeOrderID(exchangeOrderID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.order.ExchangeOrderID = exchangeOrderID
}

func (s *spotIntegrationStreamStore) ListOpenOrders(context.Context, int) ([]lifecycle.OpenOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []lifecycle.OpenOrder{s.order}, nil
}

func (s *spotIntegrationStreamStore) ListOpenOrdersForRoute(context.Context, int64, int64, int32, int32, int32) ([]lifecycle.OpenOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []lifecycle.OpenOrder{s.order}, nil
}

func (s *spotIntegrationStreamStore) ResolveOpenOrderByExchangeRef(_ context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (lifecycle.OpenOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.order.VenueID != venueID || s.order.Exchange != exchange || s.order.Market != market || !strings.EqualFold(s.order.Symbol, symbol) {
		return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
	}
	if exchangeOrderID != "" && s.order.ExchangeOrderID == exchangeOrderID || clientOrderID != "" && s.order.ClientOrderID == clientOrderID {
		return s.order, nil
	}
	return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
}

func (s *spotIntegrationStreamStore) SaveLifecycleEvent(_ context.Context, event lifecycle.Event) (lifecycle.Event, error) {
	event.EventID = 1
	s.saved <- event
	return event, nil
}

func (*spotIntegrationStreamStore) SaveRecoverySignal(context.Context, lifecycle.RecoverySignal) error {
	return nil
}

func (*spotIntegrationStreamStore) ListPendingRecoverySignals(context.Context, string) ([]lifecycle.RecoverySignal, error) {
	return nil, nil
}

func (*spotIntegrationStreamStore) MarkRecoveryResolved(context.Context, string, lifecycle.OrderState, time.Time) error {
	return nil
}

type spotIntegrationRepairBoundary struct {
	reconnected chan orderexecutor.SpotReconnectRepairRequest
	repaired    chan orderexecutor.SpotOrderEventRepairRequest
}

func (r *spotIntegrationRepairBoundary) ReconcileSpotReconnect(_ context.Context, request orderexecutor.SpotReconnectRepairRequest) error {
	r.reconnected <- request
	return nil
}

func (r *spotIntegrationRepairBoundary) ReconcileSpotOrderEvent(_ context.Context, request orderexecutor.SpotOrderEventRepairRequest) error {
	r.repaired <- request
	return nil
}

type forbiddenSpotFundingHandler struct{ called chan struct{} }

func (h *forbiddenSpotFundingHandler) HandleAccountEvent(context.Context, income.ReconciliationRoute, adapter.UserDataEvent) error {
	select {
	case h.called <- struct{}{}:
	default:
	}
	return nil
}

func waitForIntegrationCondition(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type fundingIntegrationRepo struct {
	owner                income.SessionVenue
	entries              map[string]income.Entry
	externalToSettlement map[string]string
	nextID               int64
	applyCount           int
	requests             []income.ApplyRequest
}

func newFundingIntegrationRepo(owner income.SessionVenue) *fundingIntegrationRepo {
	return &fundingIntegrationRepo{owner: owner, entries: make(map[string]income.Entry), externalToSettlement: make(map[string]string), nextID: 1}
}

func (r *fundingIntegrationRepo) FindSessionVenueAt(context.Context, int64, time.Time) (income.SessionVenue, error) {
	return r.owner, nil
}

func (r *fundingIntegrationRepo) FindBacktestSessionVenue(context.Context, int64, string, adapter.Route, time.Time) (income.SessionVenue, error) {
	return r.owner, nil
}

func (r *fundingIntegrationRepo) UpsertAndApply(_ context.Context, request income.ApplyRequest) (income.Entry, income.ApplyOutcome, error) {
	r.requests = append(r.requests, cloneFundingApplyRequest(request))
	entry := request.Entry
	if key := r.externalToSettlement[entry.ExternalTransactionID]; entry.ExternalTransactionID != "" && key != "" {
		return r.entries[key], income.ApplyOutcome{}, nil
	}
	existing, found := r.entries[entry.SettlementKey]
	if found {
		if existing.Status == income.EntryPendingActual && entry.Status == income.EntryConfirmed {
			entry.IncomeEntryID = existing.IncomeEntryID
			r.entries[entry.SettlementKey] = entry
			r.externalToSettlement[entry.ExternalTransactionID] = entry.SettlementKey
			r.applyCount++
			return entry, income.ApplyOutcome{Transitioned: true, Applied: true}, nil
		}
		return existing, income.ApplyOutcome{}, nil
	}
	entry.IncomeEntryID = r.nextID
	r.nextID++
	r.entries[entry.SettlementKey] = entry
	if entry.ExternalTransactionID != "" {
		r.externalToSettlement[entry.ExternalTransactionID] = entry.SettlementKey
	}
	outcome := income.ApplyOutcome{Created: true}
	if entry.Status == income.EntryConfirmed || entry.Status == income.EntryCalculated {
		r.applyCount++
		outcome.Applied = true
	}
	return entry, outcome, nil
}

func (r *fundingIntegrationRepo) ListAfter(context.Context, string, int64, int) ([]income.Entry, error) {
	return nil, nil
}

func (r *fundingIntegrationRepo) entryForSymbol(symbol string) income.Entry {
	for _, entry := range r.entries {
		if entry.Symbol == symbol {
			return entry
		}
	}
	return income.Entry{}
}

func (r *fundingIntegrationRepo) requestForSymbol(symbol string) income.ApplyRequest {
	for index := len(r.requests) - 1; index >= 0; index-- {
		if r.requests[index].Entry.Symbol == symbol && r.requests[index].Entry.Status == income.EntryConfirmed {
			return r.requests[index]
		}
	}
	return income.ApplyRequest{}
}

func cloneFundingApplyRequest(request income.ApplyRequest) income.ApplyRequest {
	request.Entry.CalculationDetails = append(json.RawMessage(nil), request.Entry.CalculationDetails...)
	request.Entry.RawPayload = append(json.RawMessage(nil), request.Entry.RawPayload...)
	if request.Entry.ExchangeAmountDecimal != nil {
		value := *request.Entry.ExchangeAmountDecimal
		request.Entry.ExchangeAmountDecimal = &value
	}
	request.WalletLegs = append([]income.WalletApplicationLeg(nil), request.WalletLegs...)
	return request
}

type fundingDetailAssertion struct {
	Symbol                  string `json:"symbol"`
	PositionSide            string `json:"position_side"`
	MarginMode              string `json:"margin_mode"`
	SignedQtyDecimal        string `json:"signed_qty_decimal"`
	FundingRateDecimal      string `json:"funding_rate_decimal"`
	MarkPriceDecimal        string `json:"mark_price_decimal"`
	CalculatedAmountDecimal string `json:"calculated_amount_decimal"`
	AppliedAmountDecimal    string `json:"applied_amount_decimal"`
	CalculatorVersion       string `json:"calculator_version"`
}

func assertExactFundingApplication(t *testing.T, positionMode, margin, symbol, actual string, entry income.Entry, request income.ApplyRequest) {
	t.Helper()
	calculated := map[string]map[string]string{
		"ONE_WAY": {"BTCUSDT": "-1.25", "ETHUSDT": "0.6", "ZECUSDT": "-0.0075"},
		"HEDGE":   {"BTCUSDT": "-1.5", "ETHUSDT": "-0.3", "ZECUSDT": "0.01"},
	}[positionMode][symbol]
	delta := "0"
	if positionMode == "ONE_WAY" && symbol == "BTCUSDT" {
		delta = "-0.000000000000000001"
	}
	if positionMode == "HEDGE" && symbol == "BTCUSDT" {
		delta = "-0.00000001"
	}
	if entry.CalculatedAmountDecimal != calculated || entry.AppliedAmountDecimal != actual || entry.ReconciliationDeltaDecimal != delta {
		t.Fatalf("%s totals calculated/applied/delta = %s/%s/%s, want %s/%s/%s", symbol,
			entry.CalculatedAmountDecimal, entry.AppliedAmountDecimal, entry.ReconciliationDeltaDecimal, calculated, actual, delta)
	}

	wantDetails := expectedFundingDetails(positionMode, margin, symbol)
	if positionMode == "ONE_WAY" && symbol == "BTCUSDT" {
		wantDetails[0].AppliedAmountDecimal = actual
	}
	if positionMode == "HEDGE" && symbol == "BTCUSDT" {
		wantDetails[0].AppliedAmountDecimal = "-2.50000001"
	}
	var gotDetails []fundingDetailAssertion
	if err := json.Unmarshal(entry.CalculationDetails, &gotDetails); err != nil {
		t.Fatalf("%s calculation details: %v", symbol, err)
	}
	if !reflect.DeepEqual(gotDetails, wantDetails) {
		t.Fatalf("%s calculation details = %#v, want %#v", symbol, gotDetails, wantDetails)
	}
	var rawDetails []map[string]any
	if err := json.Unmarshal(entry.CalculationDetails, &rawDetails); err != nil {
		t.Fatal(err)
	}
	for _, detail := range rawDetails {
		if _, leaked := detail["leverage"]; leaked {
			t.Fatalf("%s calculation details became leverage-dependent: %s", symbol, entry.CalculationDetails)
		}
	}
	wantWalletLegs := make([]income.WalletApplicationLeg, 0, len(wantDetails))
	for _, detail := range wantDetails {
		wantWalletLegs = append(wantWalletLegs, income.WalletApplicationLeg{
			Symbol: detail.Symbol, PositionSide: detail.PositionSide, MarginMode: detail.MarginMode, AmountDecimal: detail.AppliedAmountDecimal,
		})
	}
	if !reflect.DeepEqual(request.WalletLegs, wantWalletLegs) {
		t.Fatalf("%s wallet legs = %#v, want %#v", symbol, request.WalletLegs, wantWalletLegs)
	}
}

func expectedFundingDetails(positionMode, margin, symbol string) []fundingDetailAssertion {
	type values struct{ qty, calculated string }
	byMode := map[string]map[string][]values{
		"ONE_WAY": {
			"BTCUSDT": {{qty: "0.25", calculated: "-1.25"}},
			"ETHUSDT": {{qty: "-2", calculated: "0.6"}},
			"ZECUSDT": {{qty: "3", calculated: "-0.0075"}},
		},
		"HEDGE": {
			"BTCUSDT": {{qty: "0.5", calculated: "-2.5"}, {qty: "-0.2", calculated: "1"}},
			"ETHUSDT": {{qty: "1", calculated: "-0.3"}, {qty: "0", calculated: "0"}},
			"ZECUSDT": {{qty: "0", calculated: "0"}, {qty: "-4", calculated: "0.01"}},
		},
	}
	valuesForSymbol := byMode[positionMode][symbol]
	markPrice := map[string]string{"BTCUSDT": "50000", "ETHUSDT": "3000", "ZECUSDT": "25"}[symbol]
	details := make([]fundingDetailAssertion, 0, len(valuesForSymbol))
	for index, value := range valuesForSymbol {
		side := "BOTH"
		if positionMode == "HEDGE" {
			side = []string{"LONG", "SHORT"}[index]
		}
		details = append(details, fundingDetailAssertion{
			Symbol: symbol, PositionSide: side, MarginMode: margin, SignedQtyDecimal: value.qty,
			FundingRateDecimal: "0.0001", MarkPriceDecimal: markPrice,
			CalculatedAmountDecimal: value.calculated, AppliedAmountDecimal: value.calculated,
			CalculatorVersion: "binance-usdm-linear-v1",
		})
	}
	return details
}

func fundingIntegrationCredential() adapter.ParsedCredential {
	return adapter.ParsedCredential{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}, Raw: json.RawMessage(`{"api_key":"key","api_secret":"secret"}`)}
}

func fundingOrderScenario(kind mockserver.EventKind, qty float64) mockserver.BinanceScenario {
	step := mockserver.BinanceOrderEventStep{Kind: kind}
	if qty > 0 {
		step.Fills = fundingIntegrationFills(qty)
	}
	return fundingOrderScenarioSteps(step)
}

func fundingOrderScenarioSteps(steps ...mockserver.BinanceOrderEventStep) mockserver.BinanceScenario {
	return mockserver.BinanceScenario{Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", OrigQty: 1, Price: 50000, Events: steps}
}

func fundingIntegrationFills(qty float64) []mockserver.BinanceFill {
	return []mockserver.BinanceFill{{TradeID: "7001", Qty: qty, Price: 50000, Fee: qty * 20, FeeAsset: "USDT"}}
}

func fundingFactMap(at time.Time) map[string]adapter.FundingFact {
	return map[string]adapter.FundingFact{
		"BTCUSDT": {Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "50000", SettlementAsset: "USDT"},
		"ETHUSDT": {Symbol: "ETHUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "3000", SettlementAsset: "USDT"},
		"ZECUSDT": {Symbol: "ZECUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "25", SettlementAsset: "USDT"},
	}
}

func fundingIncomeRows(at time.Time, amounts map[string]string) []mockserver.BinanceIncome {
	return []mockserver.BinanceIncome{
		{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: amounts["BTCUSDT"], Asset: "USDT", Time: at, TranID: "9101"},
		{Symbol: "ETHUSDT", IncomeType: "FUNDING_FEE", Income: amounts["ETHUSDT"], Asset: "USDT", Time: at, TranID: "9102"},
		{Symbol: "ZECUSDT", IncomeType: "FUNDING_FEE", Income: amounts["ZECUSDT"], Asset: "USDT", Time: at, TranID: "9103"},
	}
}

func fundingZeroPositions(margin string, hedge bool) []domain.FuturesPosition {
	positions := make([]domain.FuturesPosition, 0, 6)
	for index, symbol := range []string{"BTCUSDT", "ETHUSDT", "ZECUSDT"} {
		leverage := []float64{1, 50, 125}[index]
		if hedge {
			positions = append(positions,
				domain.FuturesPosition{Symbol: symbol, PositionSide: "LONG", MarginMode: margin, SignedQtyDecimal: "0", Leverage: leverage},
				domain.FuturesPosition{Symbol: symbol, PositionSide: "SHORT", MarginMode: margin, SignedQtyDecimal: "0", Leverage: leverage + 7},
			)
		} else {
			positions = append(positions, domain.FuturesPosition{Symbol: symbol, PositionSide: "BOTH", MarginMode: margin, SignedQtyDecimal: "0", Leverage: leverage})
		}
	}
	return positions
}

func fundingOneWayFills() []lifecycle.Event {
	return []lifecycle.Event{
		fundingFill("BTCUSDT", "BUY", 0, "0.25", "one-btc"),
		fundingFill("ETHUSDT", "SELL", 0, "2", "one-eth"),
		fundingFill("ZECUSDT", "BUY", 0, "3", "one-zec"),
	}
}

func fundingHedgeFills() []lifecycle.Event {
	return []lifecycle.Event{
		fundingFill("BTCUSDT", "BUY", 1, "0.5", "hedge-btc-long"),
		fundingFill("BTCUSDT", "SELL", 2, "0.2", "hedge-btc-short"),
		fundingFill("ETHUSDT", "BUY", 1, "1", "hedge-eth-long"),
		fundingFill("ZECUSDT", "SELL", 2, "4", "hedge-zec-short"),
	}
}

func fundingFill(symbol, side string, positionSide portfoliov1.FuturesPositionSide, qty, tradeID string) lifecycle.Event {
	at := time.UnixMilli(1709999999000).UTC()
	return lifecycle.Event{
		VenueID: 50, Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures), PositionSide: positionSide,
		Side: side, ExchangeOrderID: "order-" + tradeID, ExchangeTradeID: tradeID, OccurredAt: at,
		FillDelta: lifecycle.FillDelta{ExchangeTradeID: tradeID, ExchangeOrderID: "order-" + tradeID, Symbol: symbol, QtyDecimal: qty, FillPriceDecimal: "1", TradeTime: at},
	}
}
