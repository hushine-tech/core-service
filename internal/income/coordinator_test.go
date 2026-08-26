package income

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type coordinatorRepo struct {
	owner            SessionVenue
	backtestError    error
	backtestRequests []BacktestFundingRequest
	entries          map[string]Entry
	requests         []ApplyRequest
	applyCount       int
}

func (r *coordinatorRepo) FindSessionVenueAt(context.Context, int64, time.Time) (SessionVenue, error) {
	return r.owner, nil
}

func (r *coordinatorRepo) FindBacktestSessionVenue(
	_ context.Context,
	userID int64,
	sessionID string,
	route adapter.Route,
	fundingTime time.Time,
) (SessionVenue, error) {
	r.backtestRequests = append(r.backtestRequests, BacktestFundingRequest{
		UserID: userID, SessionID: sessionID, Route: route,
		Fact: adapter.FundingFact{FundingTime: fundingTime},
	})
	if r.backtestError != nil {
		return SessionVenue{}, r.backtestError
	}
	return r.owner, nil
}

func (r *coordinatorRepo) UpsertAndApply(_ context.Context, request ApplyRequest) (Entry, ApplyOutcome, error) {
	r.requests = append(r.requests, request)
	if r.entries == nil {
		r.entries = make(map[string]Entry)
	}
	existing, found := r.entries[request.Entry.SettlementKey]
	if found && existing.Status != EntryPendingActual {
		return existing, ApplyOutcome{}, nil
	}
	if found && request.Entry.Status == EntryConfirmed {
		request.Entry.IncomeEntryID = existing.IncomeEntryID
		r.entries[request.Entry.SettlementKey] = request.Entry
		r.applyCount++
		return request.Entry, ApplyOutcome{Transitioned: true, Applied: true}, nil
	}
	request.Entry.IncomeEntryID = int64(len(r.entries) + 1)
	r.entries[request.Entry.SettlementKey] = request.Entry
	if request.Entry.Status == EntryConfirmed || request.Entry.Status == EntryCalculated {
		r.applyCount++
		return request.Entry, ApplyOutcome{Created: true, Applied: true}, nil
	}
	return request.Entry, ApplyOutcome{Created: true}, nil
}

func (r *coordinatorRepo) ListAfter(context.Context, string, int64, int) ([]Entry, error) {
	return nil, nil
}

type coordinatorFactReader struct {
	fact     adapter.FundingFact
	requests []adapter.FundingFactRequest
}

func (r *coordinatorFactReader) ReadFundingFact(_ context.Context, request adapter.FundingFactRequest) (adapter.FundingFact, error) {
	r.requests = append(r.requests, request)
	return r.fact, nil
}

type coordinatorCalculator struct {
	result   adapter.FundingSettlementResult
	requests []adapter.FundingSettlementRequest
}

func (c *coordinatorCalculator) CalculateFundingSettlement(_ context.Context, request adapter.FundingSettlementRequest) (adapter.FundingSettlementResult, error) {
	c.requests = append(c.requests, request)
	return c.result, nil
}

type coordinatorFactory struct {
	facts      adapter.FundingFactReader
	calculator adapter.FundingSettlementCalculator
}

func (f coordinatorFactory) CredentialValidator() (adapter.CredentialValidator, error) {
	return nil, adapter.CapabilityUnsupported("credential_validator")
}
func (f coordinatorFactory) PortfolioSnapshotReader() (adapter.PortfolioSnapshotReader, error) {
	return nil, adapter.CapabilityUnsupported("portfolio_snapshot_reader")
}
func (f coordinatorFactory) SymbolRulesReader() (adapter.SymbolRulesReader, error) {
	return nil, adapter.CapabilityUnsupported("symbol_rules_reader")
}
func (f coordinatorFactory) OrderExecutor() (adapter.OrderExecutor, error) {
	return nil, adapter.CapabilityUnsupported("order_executor")
}
func (f coordinatorFactory) OrderCapabilityProvider() (adapter.OrderCapabilityProvider, error) {
	return nil, adapter.CapabilityUnsupported("order_capability_provider")
}
func (f coordinatorFactory) OrderStateReader() (adapter.OrderStateReader, error) {
	return nil, adapter.CapabilityUnsupported("order_state_reader")
}
func (f coordinatorFactory) OrderCanceller() (adapter.OrderCanceller, error) {
	return nil, adapter.CapabilityUnsupported("order_canceller")
}
func (f coordinatorFactory) FundingFactReader() (adapter.FundingFactReader, error) {
	if f.facts == nil {
		return nil, adapter.CapabilityUnsupported("funding_fact_reader")
	}
	return f.facts, nil
}
func (f coordinatorFactory) FundingSettlementCalculator() (adapter.FundingSettlementCalculator, error) {
	if f.calculator == nil {
		return nil, adapter.CapabilityUnsupported("funding_settlement_calculator")
	}
	return f.calculator, nil
}

func TestFundingCoordinatorConfirmsIncomeThroughRegistryAndTask5Repository(t *testing.T) {
	at := time.Unix(500, 0).UTC()
	nextFunding := at.Add(8 * time.Hour)
	route := adapter.Route{VenueID: 20, Exchange: domain.Exchange(77), Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	facts := &coordinatorFactReader{fact: adapter.FundingFact{
		Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "100", SettlementAsset: "USDT", NextFundingTime: &nextFunding,
	}}
	calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{
		Legs:                    []adapter.FundingSettlementLeg{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2", CalculatedAmountDecimal: "-0.02", AppliedAmountDecimal: "-0.02000001"}},
		CalculatedAmountDecimal: "-0.02", AppliedAmountDecimal: "-0.02000001", ReconciliationDeltaDecimal: "-0.00000001", CalculatorVersion: "fake-v1",
	}}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), coordinatorFactory{facts: facts, calculator: calculator})
	repo := &coordinatorRepo{owner: SessionVenue{
		SessionID: "session-1", VenueID: route.VenueID, PortfolioID: 10,
		Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
		MarginMode: int16(domain.MarginModeCross), PositionMode: int16(domain.PositionModeOneWay),
	}}
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "session-1", VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour), PositionMode: "one_way", MarginMode: "cross",
		Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2"}},
	}); err != nil {
		t.Fatal(err)
	}
	coordinator := NewCoordinator(registry, repo, projector, CoordinatorConfig{})
	actual := "-0.02000001"
	confirmation, err := coordinator.ConfirmIncomeForReconciliation(context.Background(), ReconciliationRoute{Route: route}, adapter.IncomeRecord{
		ExternalTransactionID: "tran-1", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT",
		SignedAmountDecimal: actual, OccurredAt: at, RawPayload: json.RawMessage(`{"tranId":"tran-1"}`),
	})
	if err != nil {
		t.Fatalf("ConfirmIncome: %v", err)
	}
	entry, outcome := confirmation.Entry, confirmation.Outcome
	if !outcome.Applied || entry.Status != EntryConfirmed || entry.AppliedAmountDecimal != actual || repo.applyCount != 1 {
		t.Fatalf("entry=%+v outcome=%+v applies=%d", entry, outcome, repo.applyCount)
	}
	if len(facts.requests) != 1 || facts.requests[0].Route != route || len(calculator.requests) != 1 ||
		calculator.requests[0].Route != route || calculator.requests[0].ActualAmountDecimal == nil || *calculator.requests[0].ActualAmountDecimal != actual {
		t.Fatalf("fact requests=%+v calculator requests=%+v", facts.requests, calculator.requests)
	}
	if len(repo.requests[0].WalletLegs) != 1 || repo.requests[0].WalletLegs[0].AmountDecimal != actual {
		t.Fatalf("wallet legs = %+v", repo.requests[0].WalletLegs)
	}
	if confirmation.NextFundingTime == nil || !confirmation.NextFundingTime.Equal(nextFunding) {
		t.Fatalf("next Funding metadata = %v", confirmation.NextFundingTime)
	}
}

func TestFundingAccountEventCreatesPendingAndTriggersImmediateIncomeRepair(t *testing.T) {
	at := time.Unix(600, 0).UTC()
	route := adapter.Route{VenueID: 21, Exchange: domain.Exchange(78), Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures}
	facts := &coordinatorFactReader{fact: adapter.FundingFact{Symbol: "ETHUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "2000", SettlementAsset: "USDT"}}
	calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{
		Legs:                    []adapter.FundingSettlementLeg{{Symbol: "ETHUSDT", PositionSide: "LONG", MarginMode: "isolated", SignedQtyDecimal: "1", CalculatedAmountDecimal: "-0.2", AppliedAmountDecimal: "-0.2"}},
		CalculatedAmountDecimal: "-0.2", AppliedAmountDecimal: "-0.2", ReconciliationDeltaDecimal: "0", CalculatorVersion: "fake-v1",
	}}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), coordinatorFactory{facts: facts, calculator: calculator})
	repo := &coordinatorRepo{owner: SessionVenue{SessionID: "session-2", VenueID: route.VenueID, Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market), MarginMode: 2, PositionMode: 2}}
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{
		SessionID: "session-2", VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour), PositionMode: "hedge", MarginMode: "isolated",
		Positions: []domain.FuturesPosition{{Symbol: "ETHUSDT", PositionSide: "LONG", MarginMode: "isolated", SignedQtyDecimal: "1"}},
	}); err != nil {
		t.Fatal(err)
	}
	triggered := 0
	coordinator := NewCoordinator(registry, repo, projector, CoordinatorConfig{Trigger: func(got adapter.Route, sessionID, settlementKey string) {
		if got != route {
			t.Errorf("trigger route = %+v", got)
		}
		if settlementKey == "" {
			t.Error("trigger settlement key is empty")
		}
		if sessionID != "session-2" {
			t.Errorf("trigger session_id = %q", sessionID)
		}
		if len(repo.requests) != 1 || repo.requests[0].Entry.SettlementKey != settlementKey {
			t.Errorf("trigger ran before exact pending settlement persisted: requests=%+v key=%q", repo.requests, settlementKey)
		}
		triggered++
	}})
	err := coordinator.HandleAccountEvent(context.Background(), ReconciliationRoute{Route: route}, adapter.UserDataEvent{
		Kind: adapter.UserDataEventAccountUpdate, EventTime: at, TransactionTime: at,
		Account: &adapter.UserDataAccountEvent{
			Reason:    "funding_fee",
			Balances:  []adapter.AccountBalanceChange{{Asset: "USDT", BalanceChangeDecimal: "-999"}},
			Positions: []adapter.AccountPositionChange{{Symbol: "ETHUSDT", PositionSide: "LONG", MarginMode: "isolated", SignedQtyDecimal: "1"}},
		},
	})
	if err != nil {
		t.Fatalf("HandleAccountEvent: %v", err)
	}
	if triggered != 1 || len(repo.requests) != 1 {
		t.Fatalf("triggered=%d repository requests=%d", triggered, len(repo.requests))
	}
	pending := repo.requests[0].Entry
	if pending.Status != EntryPendingActual || pending.ExchangeAmountDecimal != nil || pending.AppliedAmountDecimal != "-0.2" || repo.applyCount != 0 {
		t.Fatalf("pending entry = %+v apply_count=%d", pending, repo.applyCount)
	}
	if pending.AppliedAmountDecimal == "-999" {
		t.Fatal("Account balance delta became final Income")
	}
}

func TestFundingCoordinatorDuplicateRESTRecordsConvergeWithoutSecondWalletEffect(t *testing.T) {
	at := time.Unix(700, 0).UTC()
	route := adapter.Route{VenueID: 22, Exchange: domain.Exchange(79), Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	facts := &coordinatorFactReader{fact: adapter.FundingFact{Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "100", SettlementAsset: "USDT"}}
	calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{Legs: []adapter.FundingSettlementLeg{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1", CalculatedAmountDecimal: "-0.01", AppliedAmountDecimal: "-0.01"}}, CalculatedAmountDecimal: "-0.01", AppliedAmountDecimal: "-0.01", ReconciliationDeltaDecimal: "0", CalculatorVersion: "fake-v1"}}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), coordinatorFactory{facts: facts, calculator: calculator})
	repo := &coordinatorRepo{owner: SessionVenue{SessionID: "session-3", VenueID: route.VenueID, Exchange: int16(route.Exchange), Environment: 1, Market: 2, MarginMode: 1, PositionMode: 1}}
	projector := NewPositionProjector()
	if err := projector.Recover(context.Background(), ProjectionSeed{SessionID: "session-3", VenueID: route.VenueID, SnapshotAt: at.Add(-time.Hour), PositionMode: "one_way", MarginMode: "cross", Positions: []domain.FuturesPosition{{Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"}}}); err != nil {
		t.Fatal(err)
	}
	coordinator := NewCoordinator(registry, repo, projector, CoordinatorConfig{})
	record := adapter.IncomeRecord{ExternalTransactionID: "same", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-0.01", OccurredAt: at, RawPayload: json.RawMessage(`{}`)}
	for i := 0; i < 2; i++ {
		if _, _, err := coordinator.ConfirmIncome(context.Background(), ReconciliationRoute{Route: route}, record); err != nil {
			t.Fatal(err)
		}
	}
	if repo.applyCount != 1 {
		t.Fatalf("wallet effects = %d, want 1", repo.applyCount)
	}
}

func TestFundingCoordinatorFailsClosedOnRouteOwnershipMismatch(t *testing.T) {
	registry := adapter.NewRegistry()
	repo := &coordinatorRepo{owner: SessionVenue{SessionID: "s", VenueID: 1, Exchange: 1, Environment: 1, Market: 2}}
	coordinator := NewCoordinator(registry, repo, NewPositionProjector(), CoordinatorConfig{})
	_, _, err := coordinator.ConfirmIncome(context.Background(), ReconciliationRoute{Route: adapter.Route{VenueID: 1, Exchange: 2, Environment: 1, Market: 2}}, adapter.IncomeRecord{OccurredAt: time.Now()})
	if err == nil || errors.Is(err, ErrOffline) {
		t.Fatalf("route mismatch error = %v", err)
	}
}

func TestFundingCoordinatorSettlesBacktestThroughSameRegistryCalculatorWithoutActualAmount(t *testing.T) {
	at := time.Unix(800, 0).UTC()
	route := adapter.Route{VenueID: 24, Exchange: domain.Exchange(80), Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures}
	calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{
		Legs: []adapter.FundingSettlementLeg{{
			Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "2",
			CalculatedAmountDecimal: "-0.02", AppliedAmountDecimal: "-0.02",
		}},
		CalculatedAmountDecimal: "-0.02", AppliedAmountDecimal: "-0.02", ReconciliationDeltaDecimal: "0", CalculatorVersion: "fake-v1",
	}}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), coordinatorFactory{calculator: calculator})
	repo := &coordinatorRepo{owner: SessionVenue{
		SessionID: "backtest-session", VenueID: route.VenueID, Exchange: int16(route.Exchange),
		Environment: int16(route.Environment), Market: int16(route.Market), MarginMode: 1, PositionMode: 2,
	}}
	coordinator := NewCoordinator(registry, repo, NewPositionProjector(), CoordinatorConfig{})
	entry, outcome, err := coordinator.SettleBacktestFunding(context.Background(), BacktestFundingRequest{
		UserID: 42, SessionID: "backtest-session", Route: route, PositionMode: "HEDGE",
		Fact:         adapter.FundingFact{Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.0001", MarkPriceDecimal: "100", SettlementAsset: "USDT"},
		PositionLegs: []adapter.FundingPositionLeg{{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", SignedQtyDecimal: "2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.Applied || entry.Source != SourceBacktest || entry.Status != EntryCalculated || entry.ExchangeAmountDecimal != nil || entry.ExternalTransactionID != "" {
		t.Fatalf("backtest entry=%+v outcome=%+v", entry, outcome)
	}
	if len(calculator.requests) != 1 || calculator.requests[0].ActualAmountDecimal != nil || calculator.requests[0].Route != route {
		t.Fatalf("calculator requests = %+v", calculator.requests)
	}
	if len(repo.requests) != 1 || len(repo.requests[0].WalletLegs) != 1 || repo.requests[0].WalletLegs[0].AmountDecimal != "-0.02" {
		t.Fatalf("repository requests = %+v", repo.requests)
	}
	if len(repo.backtestRequests) != 1 || repo.backtestRequests[0].UserID != 42 || repo.backtestRequests[0].SessionID != "backtest-session" ||
		repo.backtestRequests[0].Route != route || !repo.backtestRequests[0].Fact.FundingTime.Equal(at) {
		t.Fatalf("Backtest authorization requests = %+v", repo.backtestRequests)
	}
}

func TestFundingCoordinatorRejectsUnauthorizedBacktestBeforeCalculationOrMutation(t *testing.T) {
	at := time.Unix(900, 0).UTC()
	route := adapter.Route{VenueID: 25, Exchange: domain.Exchange(81), Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures}
	calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{
		Legs: []adapter.FundingSettlementLeg{{
			Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1",
			CalculatedAmountDecimal: "-0.01", AppliedAmountDecimal: "-0.01",
		}},
		CalculatedAmountDecimal: "-0.01", AppliedAmountDecimal: "-0.01", ReconciliationDeltaDecimal: "0", CalculatorVersion: "fake-v1",
	}}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), coordinatorFactory{calculator: calculator})
	wantErr := errors.New("Backtest Session is not authorized")
	repo := &coordinatorRepo{backtestError: wantErr}
	coordinator := NewCoordinator(registry, repo, NewPositionProjector(), CoordinatorConfig{})

	_, _, err := coordinator.SettleBacktestFunding(context.Background(), BacktestFundingRequest{
		UserID: 99, SessionID: "other-user-session", Route: route, PositionMode: "ONE_WAY",
		Fact: adapter.FundingFact{
			Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.0001",
			MarkPriceDecimal: "100", SettlementAsset: "USDT",
		},
		PositionLegs: []adapter.FundingPositionLeg{{
			Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1",
		}},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("unauthorized Backtest error = %v", err)
	}
	if len(calculator.requests) != 0 || len(repo.requests) != 0 || repo.applyCount != 0 {
		t.Fatalf("unauthorized Backtest reached calculation/persistence: calculator=%d requests=%d applies=%d",
			len(calculator.requests), len(repo.requests), repo.applyCount)
	}
}

func TestFundingCoordinatorBindsBacktestFactsToAuthoritativeVenueBeforeCalculation(t *testing.T) {
	at := time.Unix(1000, 0).UTC()
	route := adapter.Route{VenueID: 26, Exchange: domain.Exchange(82), Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures}
	tests := []struct {
		name   string
		owner  SessionVenue
		mutate func(*BacktestFundingRequest)
	}{
		{
			name:  "leg symbol differs from Funding fact",
			owner: SessionVenue{PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross)},
			mutate: func(request *BacktestFundingRequest) {
				request.PositionLegs[0].Symbol = "ETHUSDT"
			},
		},
		{
			name:  "request position mode differs from Venue",
			owner: SessionVenue{PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross)},
			mutate: func(request *BacktestFundingRequest) {
				request.PositionMode = "HEDGE"
				request.PositionLegs[0].PositionSide = "LONG"
			},
		},
		{
			name:  "leg position side differs from one-way Venue",
			owner: SessionVenue{PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross)},
			mutate: func(request *BacktestFundingRequest) {
				request.PositionLegs[0].PositionSide = "LONG"
			},
		},
		{
			name:  "leg position side differs from hedge Venue",
			owner: SessionVenue{PositionMode: int16(domain.PositionModeHedge), MarginMode: int16(domain.MarginModeCross)},
			mutate: func(request *BacktestFundingRequest) {
				request.PositionMode = "HEDGE"
			},
		},
		{
			name:  "leg margin mode differs from Venue",
			owner: SessionVenue{PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross)},
			mutate: func(request *BacktestFundingRequest) {
				request.PositionLegs[0].MarginMode = "isolated"
			},
		},
		{
			name:  "canonical duplicate position side",
			owner: SessionVenue{PositionMode: int16(domain.PositionModeOneWay), MarginMode: int16(domain.MarginModeCross)},
			mutate: func(request *BacktestFundingRequest) {
				request.PositionLegs = append(request.PositionLegs, adapter.FundingPositionLeg{
					Symbol: " btcusdt ", PositionSide: " both ", MarginMode: " CROSS ", SignedQtyDecimal: "1",
				})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{
				Legs: []adapter.FundingSettlementLeg{{
					Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1",
					CalculatedAmountDecimal: "-0.01", AppliedAmountDecimal: "-0.01",
				}},
				CalculatedAmountDecimal: "-0.01", AppliedAmountDecimal: "-0.01",
				ReconciliationDeltaDecimal: "0", CalculatorVersion: "fake-v1",
			}}
			registry := adapter.NewRegistry()
			registry.Register(route.Implementation(), coordinatorFactory{calculator: calculator})
			owner := test.owner
			owner.SessionID = "bound-backtest"
			owner.VenueID = route.VenueID
			owner.Exchange = int16(route.Exchange)
			owner.Environment = int16(route.Environment)
			owner.Market = int16(route.Market)
			repo := &coordinatorRepo{owner: owner}
			coordinator := NewCoordinator(registry, repo, NewPositionProjector(), CoordinatorConfig{})
			request := BacktestFundingRequest{
				UserID: 101, SessionID: owner.SessionID, Route: route, PositionMode: "ONE_WAY",
				Fact: adapter.FundingFact{
					Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.0001",
					MarkPriceDecimal: "100", SettlementAsset: "USDT",
				},
				PositionLegs: []adapter.FundingPositionLeg{{
					Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1",
				}},
			}
			test.mutate(&request)

			if _, _, err := coordinator.SettleBacktestFunding(context.Background(), request); err == nil {
				t.Fatal("Backtest fact shape not bound to authoritative Venue was accepted")
			}
			if len(calculator.requests) != 0 || len(repo.requests) != 0 || repo.applyCount != 0 {
				t.Fatalf("invalid Backtest fact reached calculation/persistence: calculator=%d requests=%d applies=%d",
					len(calculator.requests), len(repo.requests), repo.applyCount)
			}
		})
	}
}

func TestFundingCoordinatorCanonicalizesBacktestIdentifiersBeforeKeyAndPersistence(t *testing.T) {
	at := time.Unix(1100, 123000000).UTC()
	route := adapter.Route{VenueID: 27, Exchange: domain.Exchange(83), Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures}
	calculator := &coordinatorCalculator{result: adapter.FundingSettlementResult{
		Legs: []adapter.FundingSettlementLeg{{
			Symbol: " btcusdt ", PositionSide: " both ", MarginMode: " CROSS ", SignedQtyDecimal: "2.000",
			CalculatedAmountDecimal: "-0.020000", AppliedAmountDecimal: "-0.020000",
		}},
		CalculatedAmountDecimal: "-0.020000", AppliedAmountDecimal: "-0.020000",
		ReconciliationDeltaDecimal: "0", CalculatorVersion: "fake-v1",
	}}
	registry := adapter.NewRegistry()
	registry.Register(route.Implementation(), coordinatorFactory{calculator: calculator})
	repo := &coordinatorRepo{owner: SessionVenue{
		SessionID: "canonical-backtest", VenueID: route.VenueID,
		Exchange: int16(route.Exchange), Environment: int16(route.Environment), Market: int16(route.Market),
		MarginMode: int16(domain.MarginModeCross), PositionMode: int16(domain.PositionModeOneWay),
	}}
	coordinator := NewCoordinator(registry, repo, NewPositionProjector(), CoordinatorConfig{})
	canonical := BacktestFundingRequest{
		UserID: 102, SessionID: "canonical-backtest", Route: route, PositionMode: "ONE_WAY",
		Fact: adapter.FundingFact{
			Symbol: "BTCUSDT", FundingTime: at, FundingRateDecimal: "0.000100",
			MarkPriceDecimal: "100.00", SettlementAsset: "USDT",
		},
		PositionLegs: []adapter.FundingPositionLeg{{
			Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2.000",
		}},
	}
	equivalent := canonical
	equivalent.PositionMode = " one-way "
	equivalent.Fact.Symbol = " btcusdt "
	equivalent.Fact.SettlementAsset = " usdt "
	equivalent.PositionLegs = []adapter.FundingPositionLeg{{
		Symbol: " btcusdt ", PositionSide: " both ", MarginMode: " CROSS ", SignedQtyDecimal: "2.000",
	}}

	first, firstOutcome, err := coordinator.SettleBacktestFunding(context.Background(), canonical)
	if err != nil {
		t.Fatalf("canonical settlement: %v", err)
	}
	second, secondOutcome, err := coordinator.SettleBacktestFunding(context.Background(), equivalent)
	if err != nil {
		t.Fatalf("equivalent settlement: %v", err)
	}
	if first.IncomeEntryID != second.IncomeEntryID || !firstOutcome.Applied || secondOutcome.Applied || repo.applyCount != 1 {
		t.Fatalf("equivalent replay = first:%+v/%+v second:%+v/%+v applies:%d",
			first, firstOutcome, second, secondOutcome, repo.applyCount)
	}
	if len(calculator.requests) != 2 || len(repo.requests) != 2 {
		t.Fatalf("settlement calls = calculator:%d repository:%d", len(calculator.requests), len(repo.requests))
	}
	for index := range calculator.requests {
		request := calculator.requests[index]
		if request.SettlementAsset != "USDT" || request.PositionMode != "ONE_WAY" ||
			len(request.PositionLegs) != 1 || request.PositionLegs[0].Symbol != "BTCUSDT" ||
			request.PositionLegs[0].PositionSide != "BOTH" || request.PositionLegs[0].MarginMode != "cross" {
			t.Fatalf("calculator request %d identifiers = %+v", index, request)
		}
		if request.FundingRateDecimal != "0.000100" || request.MarkPriceDecimal != "100.00" ||
			request.PositionLegs[0].SignedQtyDecimal != "2.000" {
			t.Fatalf("calculator request %d altered decimals = %+v", index, request)
		}
	}
	for index := range repo.requests {
		request := repo.requests[index]
		if request.Entry.Symbol != "BTCUSDT" || request.Entry.Asset != "USDT" ||
			len(request.WalletLegs) != 1 || request.WalletLegs[0].Symbol != "BTCUSDT" ||
			request.WalletLegs[0].PositionSide != "BOTH" || request.WalletLegs[0].MarginMode != "cross" {
			t.Fatalf("repository request %d identifiers = %+v", index, request)
		}
	}
	if repo.requests[0].Entry.SettlementKey != repo.requests[1].Entry.SettlementKey {
		t.Fatalf("equivalent settlement keys differ: %q != %q", repo.requests[0].Entry.SettlementKey, repo.requests[1].Entry.SettlementKey)
	}
}
