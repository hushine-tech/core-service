//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/income"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestOrderModesUseSharedBinanceScenarioSurface(t *testing.T) {
	credential := fundingIntegrationCredential()
	for _, tc := range []struct {
		name, orderType, timeInForce, wantStatus, wantExecuted string
		postOnly                                               bool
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockserver.New()
			tc.scenario.Market = domain.MarketPerpetualFutures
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
				Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", MarginMode: domain.MarginModeCross, PositionMode: domain.PositionModeOneWay,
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
			mock.EnqueueScenario(mockserver.BinanceScenario{FundingIncomePages: []mockserver.BinanceIncomePage{
				{Rows: rows[:2]}, {Delay: 10 * time.Millisecond, Rows: rows[2:]},
			}})
			server := mock.StartHTTP(t)
			defer server.Close()
			route := adapter.Route{VenueID: 50, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			facts := fundingFactMap(at)
			factory := &fundingIntegrationFactory{
				Factory: binance.NewFactoryWithEndpoints(route, nil, binance.Endpoints{RESTBaseURL: server.URL}),
				facts:   integrationFactReader{facts: facts},
			}
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), factory)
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
			}

			mock.EnqueueScenario(mockserver.BinanceScenario{FundingIncomePages: []mockserver.BinanceIncomePage{{Rows: rows}}})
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
	mock.EnqueueScenario(mockserver.BinanceScenario{FundingIncomePages: []mockserver.BinanceIncomePage{
		{Status: http.StatusTooManyRequests, RetryAfter: "1"}, {Status: http.StatusServiceUnavailable}, {},
		{Delay: 10 * time.Millisecond, Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.25", Asset: "USDT", Time: at, TranID: "9201"}}},
		{Rows: []mockserver.BinanceIncome{{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.25", Asset: "USDT", Time: at, TranID: "9201"}}},
	}})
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

type fundingIntegrationRepo struct {
	owner                income.SessionVenue
	entries              map[string]income.Entry
	externalToSettlement map[string]string
	nextID               int64
	applyCount           int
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
	for _, symbol := range []string{"BTCUSDT", "ETHUSDT", "ZECUSDT"} {
		if hedge {
			positions = append(positions,
				domain.FuturesPosition{Symbol: symbol, PositionSide: "LONG", MarginMode: margin, SignedQtyDecimal: "0"},
				domain.FuturesPosition{Symbol: symbol, PositionSide: "SHORT", MarginMode: margin, SignedQtyDecimal: "0"},
			)
		} else {
			positions = append(positions, domain.FuturesPosition{Symbol: symbol, PositionSide: "BOTH", MarginMode: margin, SignedQtyDecimal: "0"})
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

func fundingFill(symbol, side string, positionSide int32, qty, tradeID string) lifecycle.Event {
	at := time.UnixMilli(1709999999000).UTC()
	return lifecycle.Event{
		VenueID: 50, Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures), PositionSide: positionSide,
		Side: side, ExchangeOrderID: "order-" + tradeID, ExchangeTradeID: tradeID, OccurredAt: at,
		FillDelta: lifecycle.FillDelta{ExchangeTradeID: tradeID, ExchangeOrderID: "order-" + tradeID, Symbol: symbol, QtyDecimal: qty, FillPriceDecimal: "1", TradeTime: at},
	}
}
