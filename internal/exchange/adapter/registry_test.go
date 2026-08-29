package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type testFactory struct {
	credentialValidator     CredentialValidator
	portfolioSnapshotReader PortfolioSnapshotReader
	symbolRulesReader       SymbolRulesReader
	spotRulesSnapshotReader SpotSymbolRulesSnapshotReader
	futuresLeverageManager  FuturesLeverageManager
	futuresModeReader       FuturesModeReader
	incomeHistoryReader     IncomeHistoryReader
	fundingFactReader       FundingFactReader
	fundingCalculator       FundingSettlementCalculator
	orderExecutor           OrderExecutor
	orderCapabilityProvider OrderCapabilityProvider
	orderStateReader        OrderStateReader
	orderCanceller          OrderCanceller
	userDataStream          UserDataStream
}

func (f testFactory) CredentialValidator() (CredentialValidator, error) {
	if f.credentialValidator == nil {
		return nil, CapabilityUnsupported("credential_validator")
	}
	return f.credentialValidator, nil
}

func (f testFactory) PortfolioSnapshotReader() (PortfolioSnapshotReader, error) {
	if f.portfolioSnapshotReader == nil {
		return nil, CapabilityUnsupported("portfolio_snapshot_reader")
	}
	return f.portfolioSnapshotReader, nil
}

type routeRecordingSnapshotReader struct {
	calls []PortfolioSnapshotRequest
}

func (r *routeRecordingSnapshotReader) ReadPortfolioSnapshot(_ context.Context, req PortfolioSnapshotRequest) (PortfolioSnapshot, error) {
	r.calls = append(r.calls, req)
	return PortfolioSnapshot{
		VenueID:     req.VenueID,
		Exchange:    req.Exchange,
		Environment: req.Environment,
		Market:      req.Market,
		Balances: []BalanceEntry{{
			Asset: req.Credential.Metadata["api_key"],
		}},
	}, nil
}

func TestRegistryBindsPortfolioReaderToVenueRouteBeforeCallingImplementation(t *testing.T) {
	registry := NewRegistry()
	implementation := ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketSpot,
	}
	upstream := &routeRecordingSnapshotReader{}
	registry.Register(implementation, testFactory{portfolioSnapshotReader: upstream})

	routeA := implementation.Bind(101)
	routeB := implementation.Bind(202)
	readerA, err := registry.PortfolioSnapshotReader(routeA)
	if err != nil {
		t.Fatal(err)
	}
	readerB, err := registry.PortfolioSnapshotReader(routeB)
	if err != nil {
		t.Fatal(err)
	}

	credentialA := ParsedCredential{Exchange: routeA.Exchange, Environment: routeA.Environment, Metadata: map[string]string{"api_key": "venue-a"}}
	credentialB := ParsedCredential{Exchange: routeB.Exchange, Environment: routeB.Environment, Metadata: map[string]string{"api_key": "venue-b"}}
	snapshotA, err := readerA.ReadPortfolioSnapshot(context.Background(), PortfolioSnapshotRequest{
		VenueID: 101, Exchange: routeA.Exchange, Environment: routeA.Environment, Market: routeA.Market, Credential: credentialA,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotB, err := readerB.ReadPortfolioSnapshot(context.Background(), PortfolioSnapshotRequest{
		VenueID: 202, Exchange: routeB.Exchange, Environment: routeB.Environment, Market: routeB.Market, Credential: credentialB,
	})
	if err != nil {
		t.Fatal(err)
	}
	if snapshotA.Balances[0].Asset != "venue-a" || snapshotB.Balances[0].Asset != "venue-b" {
		t.Fatalf("snapshots crossed venue credentials: A=%#v B=%#v", snapshotA, snapshotB)
	}

	_, err = readerA.ReadPortfolioSnapshot(context.Background(), PortfolioSnapshotRequest{
		VenueID: 202, Exchange: routeA.Exchange, Environment: routeA.Environment, Market: routeA.Market, Credential: credentialB,
	})
	if !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("mismatched request error = %v, want route mismatch", err)
	}
	if len(upstream.calls) != 2 {
		t.Fatalf("mismatched request reached implementation: calls=%d", len(upstream.calls))
	}
}

func (f testFactory) SymbolRulesReader() (SymbolRulesReader, error) {
	if f.symbolRulesReader == nil {
		return nil, CapabilityUnsupported("symbol_rules_reader")
	}
	return f.symbolRulesReader, nil
}

func (f testFactory) SpotSymbolRulesSnapshotReader() (SpotSymbolRulesSnapshotReader, error) {
	if f.spotRulesSnapshotReader == nil {
		return nil, CapabilityUnsupported("spot_symbol_rules_snapshot_reader")
	}
	return f.spotRulesSnapshotReader, nil
}

type routeRecordingSpotRulesReader struct {
	calls            int
	forceEnvironment bool
	environment      domain.Environment
	rules            map[string]SpotSymbolRule
	err              error
}

func (r *routeRecordingSpotRulesReader) ReadSpotSymbolRulesSnapshot(_ context.Context, req SpotSymbolRulesSnapshotRequest) (SpotSymbolRulesSnapshot, error) {
	r.calls++
	environment := req.Environment
	if r.forceEnvironment {
		environment = r.environment
	}
	return SpotSymbolRulesSnapshot{Environment: environment, RulesBySymbol: r.rules}, r.err
}

func TestRegistryBindsSpotMetadataSnapshotReaderToVenueRoute(t *testing.T) {
	implementation := ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	upstream := &routeRecordingSpotRulesReader{}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{spotRulesSnapshotReader: upstream})
	bound := implementation.Bind(101)
	reader, err := registry.SpotSymbolRulesSnapshotReader(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.ReadSpotSymbolRulesSnapshot(context.Background(), SpotSymbolRulesSnapshotRequest{
		VenueID: 202, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Symbols: []string{"BTCUSDT"},
	})
	if !errors.Is(err, ErrRouteMismatch) || upstream.calls != 0 {
		t.Fatalf("route mismatch err=%v calls=%d", err, upstream.calls)
	}
	_, err = reader.ReadSpotSymbolRulesSnapshot(context.Background(), SpotSymbolRulesSnapshotRequest{
		VenueID: 101, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Symbols: []string{"BTCUSDT"},
	})
	if err != nil || upstream.calls != 1 {
		t.Fatalf("bound call err=%v calls=%d", err, upstream.calls)
	}
}

func TestRegistryRejectsSpotMetadataSnapshotFromDifferentEnvironment(t *testing.T) {
	implementation := ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	upstream := &routeRecordingSpotRulesReader{forceEnvironment: true, environment: domain.EnvironmentBacktest}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{spotRulesSnapshotReader: upstream})
	bound := implementation.Bind(101)
	reader, err := registry.SpotSymbolRulesSnapshotReader(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.ReadSpotSymbolRulesSnapshot(context.Background(), SpotSymbolRulesSnapshotRequest{
		VenueID: 101, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Symbols: []string{"BTCUSDT"},
	})
	if !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("snapshot environment mismatch err = %v", err)
	}
}

func TestRegistryPreservesOnlyRouteMatchingPartialSpotMetadataSnapshot(t *testing.T) {
	implementation := ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	missingErr := SpotMetadataError{Code: CodeSpotSymbolMissing, Symbols: []string{"ETHUSDT"}}
	tests := []struct {
		name            string
		environment     domain.Environment
		wantRouteError  bool
		wantPartialRule bool
	}{
		{name: "matching route", environment: domain.EnvironmentDemo, wantPartialRule: true},
		{name: "wrong environment", environment: domain.EnvironmentBacktest, wantRouteError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			upstream := &routeRecordingSpotRulesReader{
				forceEnvironment: true,
				environment:      tc.environment,
				rules:            map[string]SpotSymbolRule{"BTCUSDT": {Symbol: "BTCUSDT"}},
				err:              missingErr,
			}
			registry := NewRegistry()
			registry.Register(implementation, testFactory{spotRulesSnapshotReader: upstream})
			reader, err := registry.SpotSymbolRulesSnapshotReader(implementation.Bind(101))
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := reader.ReadSpotSymbolRulesSnapshot(context.Background(), SpotSymbolRulesSnapshotRequest{
				VenueID: 101, Exchange: implementation.Exchange, Environment: implementation.Environment, Market: implementation.Market,
				Symbols: []string{"BTCUSDT", "ETHUSDT"},
			})
			if tc.wantRouteError {
				if !errors.Is(err, ErrRouteMismatch) {
					t.Fatalf("error=%v, want route mismatch", err)
				}
				return
			}
			var typed SpotMetadataError
			if !errors.As(err, &typed) || snapshot.RulesBySymbol["BTCUSDT"].Symbol != "BTCUSDT" {
				t.Fatalf("snapshot=%#v error=%v", snapshot, err)
			}
		})
	}
}

type routeRecordingOrderExecutor struct {
	calls int
}

func (e *routeRecordingOrderExecutor) PlaceOrder(context.Context, OrderRequest) (OrderResult, error) {
	e.calls++
	return OrderResult{}, nil
}

type routeRecordingSymbolRulesReader struct {
	calls int
}

func (r *routeRecordingSymbolRulesReader) ReadSymbolRules(context.Context, SymbolRulesRequest) (SymbolRules, error) {
	r.calls++
	return SymbolRules{}, nil
}

func TestRegistryRejectsMismatchedOrderAndRulesRoutesBeforeImplementation(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketSpot,
	}
	executor := &routeRecordingOrderExecutor{}
	rules := &routeRecordingSymbolRulesReader{}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{orderExecutor: executor, symbolRulesReader: rules})
	bound := implementation.Bind(101)

	boundExecutor, err := registry.OrderExecutor(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = boundExecutor.PlaceOrder(context.Background(), OrderRequest{
		VenueID: 202, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market,
	})
	if !errors.Is(err, ErrRouteMismatch) || executor.calls != 0 {
		t.Fatalf("order mismatch error=%v calls=%d", err, executor.calls)
	}

	boundRules, err := registry.SymbolRulesReader(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = boundRules.ReadSymbolRules(context.Background(), SymbolRulesRequest{
		VenueID: 101, Exchange: bound.Exchange, Environment: bound.Environment, Market: domain.MarketPerpetualFutures,
	})
	if !errors.Is(err, ErrRouteMismatch) || rules.calls != 0 {
		t.Fatalf("rules mismatch error=%v calls=%d", err, rules.calls)
	}
}

type routeCapabilityRecorder struct {
	calls int
}

type fundingCapabilityRecorder struct {
	incomeRequests    []IncomeHistoryRequest
	factRequests      []FundingFactRequest
	settlementRequest []FundingSettlementRequest
}

func (r *fundingCapabilityRecorder) ListIncome(_ context.Context, req IncomeHistoryRequest) (IncomeHistoryPage, error) {
	r.incomeRequests = append(r.incomeRequests, req)
	return IncomeHistoryPage{}, nil
}

func (r *fundingCapabilityRecorder) CalculateFundingSettlement(_ context.Context, req FundingSettlementRequest) (FundingSettlementResult, error) {
	r.settlementRequest = append(r.settlementRequest, req)
	return FundingSettlementResult{}, nil
}

func (r *fundingCapabilityRecorder) ReadFundingFact(_ context.Context, req FundingFactRequest) (FundingFact, error) {
	r.factRequests = append(r.factRequests, req)
	return FundingFact{}, nil
}

type fixedCredentialValidator struct {
	calls  int
	parsed ParsedCredential
}

func (v *fixedCredentialValidator) ValidateCredential(context.Context, json.RawMessage) (ParsedCredential, error) {
	v.calls++
	return v.parsed, nil
}

type fixedOrderCapabilityProvider struct {
	calls      int
	capability OrderCapability
}

func (p *fixedOrderCapabilityProvider) OrderCapability(context.Context, ParsedCredential) (OrderCapability, error) {
	p.calls++
	return p.capability, nil
}

func (r *routeCapabilityRecorder) QueryRecoverySnapshot(context.Context, RecoverySnapshotRequest) (OrderState, []FillDelta, error) {
	r.calls++
	return OrderState{}, nil, nil
}

func (r *routeCapabilityRecorder) CancelOrder(context.Context, CancelOrderRequest) (CancelOrderResult, error) {
	r.calls++
	return CancelOrderResult{}, nil
}

func (r *routeCapabilityRecorder) Listen(context.Context, UserDataStreamRequest, func(context.Context, UserDataEvent) error) error {
	r.calls++
	return nil
}

func (r *routeCapabilityRecorder) GetFuturesLeverage(context.Context, FuturesLeverageRequest) (FuturesLeverageState, error) {
	r.calls++
	return FuturesLeverageState{}, nil
}

func (r *routeCapabilityRecorder) SetFuturesLeverage(context.Context, FuturesLeverageRequest) (FuturesLeverageState, error) {
	r.calls++
	return FuturesLeverageState{}, nil
}

type routeRecordingFuturesModeReader struct {
	positionCalls []FuturesModeRequest
	marginCalls   []FuturesModeRequest
}

func (r *routeRecordingFuturesModeReader) GetFuturesPositionMode(_ context.Context, req FuturesModeRequest) (string, error) {
	r.positionCalls = append(r.positionCalls, req)
	return "one_way", nil
}

func (r *routeRecordingFuturesModeReader) GetFuturesSymbolMarginMode(_ context.Context, req FuturesModeRequest) (string, error) {
	r.marginCalls = append(r.marginCalls, req)
	return "cross", nil
}

func TestRegistryBindsFuturesModeReaderToVenueRouteBeforeImplementation(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	bound := implementation.Bind(101)
	upstream := &routeRecordingFuturesModeReader{}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{futuresModeReader: upstream})

	reader, err := registry.FuturesModeReader(bound)
	if err != nil {
		t.Fatal(err)
	}
	credential := ParsedCredential{Exchange: bound.Exchange, Environment: bound.Environment}
	position, err := reader.GetFuturesPositionMode(context.Background(), FuturesModeRequest{
		VenueID: bound.VenueID, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Credential: credential,
	})
	if err != nil || position != "one_way" {
		t.Fatalf("GetFuturesPositionMode() = %q, %v", position, err)
	}
	margin, err := reader.GetFuturesSymbolMarginMode(context.Background(), FuturesModeRequest{
		VenueID: bound.VenueID, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Symbol: "ETHUSDT", Credential: credential,
	})
	if err != nil || margin != "cross" {
		t.Fatalf("GetFuturesSymbolMarginMode() = %q, %v", margin, err)
	}
	if len(upstream.positionCalls) != 1 || len(upstream.marginCalls) != 1 {
		t.Fatalf("upstream calls = positions:%d margins:%d", len(upstream.positionCalls), len(upstream.marginCalls))
	}

	_, err = reader.GetFuturesPositionMode(context.Background(), FuturesModeRequest{
		VenueID: 202, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Credential: credential,
	})
	if !errors.Is(err, ErrRouteMismatch) || len(upstream.positionCalls) != 1 {
		t.Fatalf("mismatched mode read err=%v calls=%d", err, len(upstream.positionCalls))
	}
	_, err = reader.GetFuturesSymbolMarginMode(context.Background(), FuturesModeRequest{
		VenueID: 202, Exchange: bound.Exchange, Environment: bound.Environment, Market: bound.Market, Symbol: "ETHUSDT", Credential: credential,
	})
	if !errors.Is(err, ErrRouteMismatch) || len(upstream.marginCalls) != 1 {
		t.Fatalf("mismatched margin-mode read err=%v calls=%d", err, len(upstream.marginCalls))
	}
}

func TestRegistryKeepsOKXFuturesModeReadFailClosed(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange: domain.ExchangeOKX, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{})

	_, err := registry.FuturesModeReader(implementation.Bind(101))
	if !errors.Is(err, ErrCapabilityUnsupported) {
		t.Fatalf("FuturesModeReader() error = %v, want typed capability unsupported", err)
	}
}

func TestRegistryRejectsMismatchedStateCancelStreamAndLeverageBeforeImplementation(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	recorder := &routeCapabilityRecorder{}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{
		futuresLeverageManager: recorder,
		orderStateReader:       recorder,
		orderCanceller:         recorder,
		userDataStream:         recorder,
	})
	bound := implementation.Bind(101)
	mismatch := implementation.Bind(202)

	stateReader, err := registry.OrderStateReader(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = stateReader.QueryRecoverySnapshot(context.Background(), RecoverySnapshotRequest{
		VenueID: mismatch.VenueID, Exchange: mismatch.Exchange, Environment: mismatch.Environment, Market: mismatch.Market,
	})
	if !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("state error = %v", err)
	}

	canceller, err := registry.OrderCanceller(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = canceller.CancelOrder(context.Background(), CancelOrderRequest{
		VenueID: mismatch.VenueID, Exchange: mismatch.Exchange, Environment: mismatch.Environment, Market: mismatch.Market,
	})
	if !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("cancel error = %v", err)
	}

	stream, err := registry.UserDataStream(bound)
	if err != nil {
		t.Fatal(err)
	}
	err = stream.Listen(context.Background(), UserDataStreamRequest{
		VenueID: mismatch.VenueID, Exchange: mismatch.Exchange, Environment: mismatch.Environment, Market: mismatch.Market,
	}, nil)
	if !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("stream error = %v", err)
	}

	leverage, err := registry.FuturesLeverageManager(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = leverage.GetFuturesLeverage(context.Background(), FuturesLeverageRequest{
		VenueID: mismatch.VenueID, Exchange: mismatch.Exchange, Environment: mismatch.Environment, Market: mismatch.Market,
	})
	if !errors.Is(err, ErrRouteMismatch) {
		t.Fatalf("leverage error = %v", err)
	}
	if recorder.calls != 0 {
		t.Fatalf("mismatched calls reached implementation: %d", recorder.calls)
	}
}

func TestRegistryBindsCredentialAndOrderCapabilityToResolvedRoute(t *testing.T) {
	implementation := ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	validator := &fixedCredentialValidator{parsed: ParsedCredential{}}
	provider := &fixedOrderCapabilityProvider{capability: OrderCapability{Market: domain.MarketSpot}}
	registry := NewRegistry()
	registry.Register(implementation, testFactory{credentialValidator: validator, orderCapabilityProvider: provider})
	bound := implementation.Bind(101)

	boundValidator, err := registry.CredentialValidator(bound)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := boundValidator.ValidateCredential(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Exchange != bound.Exchange || parsed.Environment != bound.Environment {
		t.Fatalf("parsed credential route = exchange:%v environment:%v", parsed.Exchange, parsed.Environment)
	}

	boundProvider, err := registry.OrderCapabilityProvider(bound)
	if err != nil {
		t.Fatal(err)
	}
	_, err = boundProvider.OrderCapability(context.Background(), ParsedCredential{Exchange: domain.ExchangeOKX, Environment: bound.Environment})
	if !errors.Is(err, ErrRouteMismatch) || provider.calls != 0 {
		t.Fatalf("credential mismatch error=%v provider calls=%d", err, provider.calls)
	}
	capability, err := boundProvider.OrderCapability(context.Background(), parsed)
	if err != nil {
		t.Fatal(err)
	}
	if capability.Market != bound.Market || provider.calls != 1 {
		t.Fatalf("capability=%+v provider calls=%d", capability, provider.calls)
	}
}

func (f testFactory) OrderExecutor() (OrderExecutor, error) {
	if f.orderExecutor == nil {
		return nil, CapabilityUnsupported("order_executor")
	}
	return f.orderExecutor, nil
}

func (f testFactory) OrderCapabilityProvider() (OrderCapabilityProvider, error) {
	if f.orderCapabilityProvider == nil {
		return nil, CapabilityUnsupported("order_capability_provider")
	}
	return f.orderCapabilityProvider, nil
}

func (f testFactory) OrderStateReader() (OrderStateReader, error) {
	if f.orderStateReader == nil {
		return nil, CapabilityUnsupported("order_state_reader")
	}
	return f.orderStateReader, nil
}

func (f testFactory) OrderCanceller() (OrderCanceller, error) {
	if f.orderCanceller == nil {
		return nil, CapabilityUnsupported("order_canceller")
	}
	return f.orderCanceller, nil
}

func (f testFactory) FuturesLeverageManager() (FuturesLeverageManager, error) {
	if f.futuresLeverageManager == nil {
		return nil, CapabilityUnsupported("futures_leverage_manager")
	}
	return f.futuresLeverageManager, nil
}

func (f testFactory) FuturesModeReader() (FuturesModeReader, error) {
	if f.futuresModeReader == nil {
		return nil, CapabilityUnsupported("futures_mode_reader")
	}
	return f.futuresModeReader, nil
}

func (f testFactory) IncomeHistoryReader() (IncomeHistoryReader, error) {
	if f.incomeHistoryReader == nil {
		return nil, CapabilityUnsupported("income_history_reader")
	}
	return f.incomeHistoryReader, nil
}

func (f testFactory) FundingFactReader() (FundingFactReader, error) {
	if f.fundingFactReader == nil {
		return nil, CapabilityUnsupported("funding_fact_reader")
	}
	return f.fundingFactReader, nil
}

func (f testFactory) FundingSettlementCalculator() (FundingSettlementCalculator, error) {
	if f.fundingCalculator == nil {
		return nil, CapabilityUnsupported("funding_settlement_calculator")
	}
	return f.fundingCalculator, nil
}

func (f testFactory) UserDataStream() (UserDataStream, error) {
	if f.userDataStream == nil {
		return nil, CapabilityUnsupported("user_data_stream")
	}
	return f.userDataStream, nil
}

type testOrderExecutor struct{}

func (testOrderExecutor) PlaceOrder(context.Context, OrderRequest) (OrderResult, error) {
	return OrderResult{}, nil
}

type testOrderCapabilityProvider struct{}

func (testOrderCapabilityProvider) OrderCapability(context.Context, ParsedCredential) (OrderCapability, error) {
	return OrderCapability{Market: domain.MarketPerpetualFutures, OrderTypes: []string{"MARKET"}}, nil
}

type testUserDataStream struct{}

func (testUserDataStream) Listen(context.Context, UserDataStreamRequest, func(context.Context, UserDataEvent) error) error {
	return nil
}

func TestRegistryReturnsCapabilityForRegisteredRoute(t *testing.T) {
	registry := NewRegistry()
	route := Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), testFactory{orderExecutor: testOrderExecutor{}})

	executor, err := registry.OrderExecutor(route)
	if err != nil {
		t.Fatalf("OrderExecutor() error = %v", err)
	}
	if executor == nil {
		t.Fatal("OrderExecutor() = nil, want capability")
	}
}

func TestRegistryReturnsOrderCapabilityProviderForRegisteredRoute(t *testing.T) {
	registry := NewRegistry()
	route := Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), testFactory{orderCapabilityProvider: testOrderCapabilityProvider{}})

	provider, err := registry.OrderCapabilityProvider(route)
	if err != nil {
		t.Fatalf("OrderCapabilityProvider() error = %v", err)
	}
	capability, err := provider.OrderCapability(context.Background(), ParsedCredential{})
	if err != nil {
		t.Fatalf("OrderCapability() error = %v", err)
	}
	if capability.Market != domain.MarketPerpetualFutures {
		t.Fatalf("Market = %v, want perpetual futures", capability.Market)
	}
}

func TestRegistryReturnsUserDataStreamForRegisteredRoute(t *testing.T) {
	registry := NewRegistry()
	route := Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), testFactory{userDataStream: testUserDataStream{}})

	stream, err := registry.UserDataStream(route)
	if err != nil {
		t.Fatalf("UserDataStream() error = %v", err)
	}
	if stream == nil {
		t.Fatal("UserDataStream() = nil, want capability")
	}
}

func TestUserDataOrderEventShape(t *testing.T) {
	event := UserDataOrderEvent{
		EventSource:                 "websocket",
		EventTime:                   time.Unix(1700000000, 0).UTC(),
		Symbol:                      "ETHUSDT",
		ClientOrderID:               "cid-1",
		ExchangeOrderID:             "1001",
		ExchangeTradeID:             "9001",
		Side:                        "BUY",
		PositionSide:                "LONG",
		OrderType:                   "LIMIT",
		TimeInForce:                 "GTC",
		OrderStatus:                 "PARTIALLY_FILLED",
		ExecutionType:               "TRADE",
		LastFilledQtyDecimal:        "0.2",
		LastFilledPriceDecimal:      "2000",
		AccumulatedFilledQtyDecimal: "0.2",
		FeeDecimal:                  "0.08",
		FeeAsset:                    "USDT",
		ReduceOnly:                  false,
	}
	if event.ExchangeTradeID != "9001" || event.LastFilledQtyDecimal != "0.2" {
		t.Fatalf("unexpected event: %+v", event)
	}
}

func TestRegistryRejectsUnsupportedRoute(t *testing.T) {
	registry := NewRegistry()
	_, err := registry.OrderExecutor(Route{
		Exchange:    domain.ExchangeOKX,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	})
	if !errors.Is(err, ErrRouteUnsupported) {
		t.Fatalf("OrderExecutor() error = %v, want route unsupported", err)
	}
}

func TestRegistryRejectsUnsupportedUserDataStream(t *testing.T) {
	registry := NewRegistry()
	route := Route{
		Exchange:    domain.ExchangeOKX,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), testFactory{})

	_, err := registry.UserDataStream(route)
	if !errors.Is(err, ErrCapabilityUnsupported) {
		t.Fatalf("UserDataStream() error = %v, want capability unsupported", err)
	}
}

func TestRegistryRejectsUnsupportedCapability(t *testing.T) {
	registry := NewRegistry()
	route := Route{
		Exchange:    domain.ExchangeOKX,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), testFactory{})

	_, err := registry.OrderExecutor(route)
	if !errors.Is(err, ErrCapabilityUnsupported) {
		t.Fatalf("OrderExecutor() error = %v, want capability unsupported", err)
	}
}

func TestRegistryRejectsUnsupportedOrderCapabilityProvider(t *testing.T) {
	registry := NewRegistry()
	route := Route{
		Exchange:    domain.ExchangeOKX,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), testFactory{})

	_, err := registry.OrderCapabilityProvider(route)
	if !errors.Is(err, ErrCapabilityUnsupported) {
		t.Fatalf("OrderCapabilityProvider() error = %v, want capability unsupported", err)
	}
}
