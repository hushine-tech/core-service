package adapter

import (
	"context"
	"encoding/json"

	"github.com/hushine-tech/core-service/internal/domain"
)

type Registry struct {
	factories map[ImplementationRoute]Factory
}

func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[ImplementationRoute]Factory),
	}
}

func (r *Registry) Close() error {
	if r == nil {
		return nil
	}
	var firstErr error
	for _, factory := range r.factories {
		if closer, ok := factory.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (r *Registry) Register(route ImplementationRoute, factory Factory) {
	if r.factories == nil {
		r.factories = make(map[ImplementationRoute]Factory)
	}
	r.factories[route] = factory
}

func (r *Registry) factory(route Route) (Factory, error) {
	if r == nil || r.factories == nil {
		return nil, RouteUnsupported(route)
	}
	factory := r.factories[route.Implementation()]
	if factory == nil {
		return nil, RouteUnsupported(route)
	}
	return factory, nil
}

func (r *Registry) CredentialValidator(route Route) (CredentialValidator, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	validator, err := factory.CredentialValidator()
	if err != nil {
		return nil, err
	}
	return boundCredentialValidator{route: route, validator: validator}, nil
}

type boundCredentialValidator struct {
	route     Route
	validator CredentialValidator
}

func (v boundCredentialValidator) ValidateCredential(ctx context.Context, raw json.RawMessage) (ParsedCredential, error) {
	parsed, err := v.validator.ValidateCredential(ctx, raw)
	if err != nil {
		return ParsedCredential{}, err
	}
	if parsed.Exchange != 0 && parsed.Exchange != v.route.Exchange {
		return ParsedCredential{}, RouteMismatch(v.route, "parsed credential exchange does not match bound route")
	}
	if parsed.Environment != 0 && parsed.Environment != v.route.Environment {
		return ParsedCredential{}, RouteMismatch(v.route, "parsed credential environment does not match bound route")
	}
	parsed.Exchange = v.route.Exchange
	parsed.Environment = v.route.Environment
	return parsed, nil
}

func (r *Registry) PortfolioSnapshotReader(route Route) (PortfolioSnapshotReader, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	reader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		return nil, err
	}
	return boundPortfolioSnapshotReader{route: route, reader: reader}, nil
}

type boundPortfolioSnapshotReader struct {
	route  Route
	reader PortfolioSnapshotReader
}

func (r boundPortfolioSnapshotReader) ReadPortfolioSnapshot(ctx context.Context, req PortfolioSnapshotRequest) (PortfolioSnapshot, error) {
	requestRoute := Route{
		VenueID:     req.VenueID,
		Exchange:    req.Exchange,
		Environment: req.Environment,
		Market:      req.Market,
	}
	if requestRoute != r.route {
		return PortfolioSnapshot{}, RouteMismatch(requestRoute, "portfolio snapshot request does not match bound route")
	}
	if req.Credential.Exchange != 0 && req.Credential.Exchange != r.route.Exchange {
		return PortfolioSnapshot{}, RouteMismatch(requestRoute, "credential exchange does not match bound route")
	}
	if req.Credential.Environment != 0 && req.Credential.Environment != r.route.Environment {
		return PortfolioSnapshot{}, RouteMismatch(requestRoute, "credential environment does not match bound route")
	}
	return r.reader.ReadPortfolioSnapshot(ctx, req)
}

func (r *Registry) SymbolRulesReader(route Route) (SymbolRulesReader, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	reader, err := factory.SymbolRulesReader()
	if err != nil {
		return nil, err
	}
	return boundSymbolRulesReader{route: route, reader: reader}, nil
}

func (r *Registry) SpotSymbolRulesSnapshotReader(route Route) (SpotSymbolRulesSnapshotReader, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	spotFactory, ok := factory.(SpotSymbolRulesSnapshotReaderFactory)
	if !ok {
		return nil, CapabilityUnsupported("spot_symbol_rules_snapshot_reader")
	}
	reader, err := spotFactory.SpotSymbolRulesSnapshotReader()
	if err != nil {
		return nil, err
	}
	return boundSpotSymbolRulesSnapshotReader{route: route, reader: reader}, nil
}

type boundSpotSymbolRulesSnapshotReader struct {
	route  Route
	reader SpotSymbolRulesSnapshotReader
}

func (r boundSpotSymbolRulesSnapshotReader) ReadSpotSymbolRulesSnapshot(ctx context.Context, req SpotSymbolRulesSnapshotRequest) (SpotSymbolRulesSnapshot, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return SpotSymbolRulesSnapshot{}, err
	}
	snapshot, err := r.reader.ReadSpotSymbolRulesSnapshot(ctx, req)
	if spotSnapshotHasIdentity(snapshot) && snapshot.Environment != r.route.Environment {
		return SpotSymbolRulesSnapshot{}, RouteMismatch(requestRoute, "Spot metadata environment does not match bound route")
	}
	if err != nil {
		return snapshot, err
	}
	if snapshot.Environment != r.route.Environment {
		return SpotSymbolRulesSnapshot{}, RouteMismatch(requestRoute, "Spot metadata environment does not match bound route")
	}
	return snapshot, nil
}

func spotSnapshotHasIdentity(snapshot SpotSymbolRulesSnapshot) bool {
	return len(snapshot.RulesBySymbol) > 0 || snapshot.Endpoint != "" || !snapshot.ReadAt.IsZero()
}

func (r *Registry) SpotRiskFactsReader(route Route) (SpotRiskFactsReader, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	spotFactory, ok := factory.(SpotRiskFactsReaderFactory)
	if !ok {
		return nil, CapabilityUnsupported("spot_risk_facts_reader")
	}
	reader, err := spotFactory.SpotRiskFactsReader()
	if err != nil {
		return nil, err
	}
	return boundSpotRiskFactsReader{route: route, reader: reader}, nil
}

type boundSpotRiskFactsReader struct {
	route  Route
	reader SpotRiskFactsReader
}

func (r boundSpotRiskFactsReader) ReadSpotRiskFacts(ctx context.Context, req SpotRiskFactsRequest) (SpotRiskFactsSnapshot, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return SpotRiskFactsSnapshot{}, err
	}
	return r.reader.ReadSpotRiskFacts(ctx, req)
}

type boundSymbolRulesReader struct {
	route  Route
	reader SymbolRulesReader
}

func (r boundSymbolRulesReader) ReadSymbolRules(ctx context.Context, req SymbolRulesRequest) (SymbolRules, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return SymbolRules{}, err
	}
	return r.reader.ReadSymbolRules(ctx, req)
}

func (r *Registry) FuturesModeReader(route Route) (FuturesModeReader, error) {
	if route.Market != domain.MarketPerpetualFutures {
		return nil, CapabilityUnsupported("futures_mode_reader")
	}
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	modeFactory, ok := factory.(FuturesModeReaderFactory)
	if !ok {
		return nil, CapabilityUnsupported("futures_mode_reader")
	}
	reader, err := modeFactory.FuturesModeReader()
	if err != nil {
		return nil, err
	}
	return boundFuturesModeReader{route: route, reader: reader}, nil
}

type boundFuturesModeReader struct {
	route  Route
	reader FuturesModeReader
}

func (r boundFuturesModeReader) GetFuturesPositionMode(ctx context.Context, req FuturesModeRequest) (string, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return "", err
	}
	return r.reader.GetFuturesPositionMode(ctx, req)
}

func (r boundFuturesModeReader) GetFuturesSymbolMarginMode(ctx context.Context, req FuturesModeRequest) (string, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return "", err
	}
	return r.reader.GetFuturesSymbolMarginMode(ctx, req)
}

func (r *Registry) FuturesLeverageManager(route Route) (FuturesLeverageManager, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	leverageFactory, ok := factory.(FuturesLeverageManagerFactory)
	if !ok {
		return nil, CapabilityUnsupported("futures_leverage_manager")
	}
	manager, err := leverageFactory.FuturesLeverageManager()
	if err != nil {
		return nil, err
	}
	return boundFuturesLeverageManager{route: route, manager: manager}, nil
}

type boundFuturesLeverageManager struct {
	route   Route
	manager FuturesLeverageManager
}

func (m boundFuturesLeverageManager) GetFuturesLeverage(ctx context.Context, req FuturesLeverageRequest) (FuturesLeverageState, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(m.route, requestRoute, req.Credential); err != nil {
		return FuturesLeverageState{}, err
	}
	return m.manager.GetFuturesLeverage(ctx, req)
}

func (m boundFuturesLeverageManager) SetFuturesLeverage(ctx context.Context, req FuturesLeverageRequest) (FuturesLeverageState, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(m.route, requestRoute, req.Credential); err != nil {
		return FuturesLeverageState{}, err
	}
	return m.manager.SetFuturesLeverage(ctx, req)
}

func (r *Registry) OrderExecutor(route Route) (OrderExecutor, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	executor, err := factory.OrderExecutor()
	if err != nil {
		return nil, err
	}
	return boundOrderExecutor{route: route, executor: executor}, nil
}

type boundOrderExecutor struct {
	route    Route
	executor OrderExecutor
}

func (r boundOrderExecutor) PlaceOrder(ctx context.Context, req OrderRequest) (OrderResult, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return OrderResult{}, err
	}
	return r.executor.PlaceOrder(ctx, req)
}

func validateBoundRoute(bound, request Route, credential ParsedCredential) error {
	if request != bound {
		return RouteMismatch(request, "request does not match bound route")
	}
	if credential.Exchange != 0 && credential.Exchange != bound.Exchange {
		return RouteMismatch(request, "credential exchange does not match bound route")
	}
	if credential.Environment != 0 && credential.Environment != bound.Environment {
		return RouteMismatch(request, "credential environment does not match bound route")
	}
	return nil
}

func (r *Registry) OrderCapabilityProvider(route Route) (OrderCapabilityProvider, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	provider, err := factory.OrderCapabilityProvider()
	if err != nil {
		return nil, err
	}
	return boundOrderCapabilityProvider{route: route, provider: provider}, nil
}

type boundOrderCapabilityProvider struct {
	route    Route
	provider OrderCapabilityProvider
}

func (p boundOrderCapabilityProvider) OrderCapability(ctx context.Context, credential ParsedCredential) (OrderCapability, error) {
	if err := validateBoundRoute(p.route, p.route, credential); err != nil {
		return OrderCapability{}, err
	}
	capability, err := p.provider.OrderCapability(ctx, credential)
	if err != nil {
		return OrderCapability{}, err
	}
	if capability.Market != 0 && capability.Market != p.route.Market {
		return OrderCapability{}, RouteMismatch(p.route, "order capability market does not match bound route")
	}
	capability.Market = p.route.Market
	return capability, nil
}

func (r *Registry) OrderStateReader(route Route) (OrderStateReader, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	reader, err := factory.OrderStateReader()
	if err != nil {
		return nil, err
	}
	return boundOrderStateReader{route: route, reader: reader}, nil
}

type boundOrderStateReader struct {
	route  Route
	reader OrderStateReader
}

func (r boundOrderStateReader) QueryRecoverySnapshot(ctx context.Context, req RecoverySnapshotRequest) (OrderState, []FillDelta, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(r.route, requestRoute, req.Credential); err != nil {
		return OrderState{}, nil, err
	}
	return r.reader.QueryRecoverySnapshot(ctx, req)
}

func (r *Registry) OrderCanceller(route Route) (OrderCanceller, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	canceller, err := factory.OrderCanceller()
	if err != nil {
		return nil, err
	}
	return boundOrderCanceller{route: route, canceller: canceller}, nil
}

type boundOrderCanceller struct {
	route     Route
	canceller OrderCanceller
}

func (c boundOrderCanceller) CancelOrder(ctx context.Context, req CancelOrderRequest) (CancelOrderResult, error) {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(c.route, requestRoute, req.Credential); err != nil {
		return CancelOrderResult{}, err
	}
	return c.canceller.CancelOrder(ctx, req)
}

func (r *Registry) UserDataStream(route Route) (UserDataStream, error) {
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	streamFactory, ok := factory.(UserDataStreamFactory)
	if !ok {
		return nil, CapabilityUnsupported("user_data_stream")
	}
	stream, err := streamFactory.UserDataStream()
	if err != nil {
		return nil, err
	}
	return boundUserDataStream{route: route, stream: stream}, nil
}

type boundUserDataStream struct {
	route  Route
	stream UserDataStream
}

func (s boundUserDataStream) Listen(ctx context.Context, req UserDataStreamRequest, handle func(context.Context, UserDataEvent) error) error {
	requestRoute := Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market}
	if err := validateBoundRoute(s.route, requestRoute, req.Credential); err != nil {
		return err
	}
	return s.stream.Listen(ctx, req, handle)
}

func (r *Registry) IncomeHistoryReader(route Route) (IncomeHistoryReader, error) {
	if route.Market != domain.MarketPerpetualFutures {
		return nil, CapabilityUnsupported("income_history_reader")
	}
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	readerFactory, ok := factory.(IncomeHistoryReaderFactory)
	if !ok {
		return nil, CapabilityUnsupported("income_history_reader")
	}
	reader, err := readerFactory.IncomeHistoryReader()
	if err != nil {
		return nil, err
	}
	return boundIncomeHistoryReader{route: route, reader: reader}, nil
}

type boundIncomeHistoryReader struct {
	route  Route
	reader IncomeHistoryReader
}

func (r boundIncomeHistoryReader) ListIncome(ctx context.Context, req IncomeHistoryRequest) (IncomeHistoryPage, error) {
	if err := validateBoundRoute(r.route, r.route, req.Credential); err != nil {
		return IncomeHistoryPage{}, err
	}
	req.Route = r.route
	return r.reader.ListIncome(ctx, req)
}

func (r *Registry) FundingFactReader(route Route) (FundingFactReader, error) {
	if route.Market != domain.MarketPerpetualFutures {
		return nil, CapabilityUnsupported("funding_fact_reader")
	}
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	readerFactory, ok := factory.(FundingFactReaderFactory)
	if !ok {
		return nil, CapabilityUnsupported("funding_fact_reader")
	}
	reader, err := readerFactory.FundingFactReader()
	if err != nil {
		return nil, err
	}
	return boundFundingFactReader{route: route, reader: reader}, nil
}

type boundFundingFactReader struct {
	route  Route
	reader FundingFactReader
}

func (r boundFundingFactReader) ReadFundingFact(ctx context.Context, req FundingFactRequest) (FundingFact, error) {
	req.Route = r.route
	return r.reader.ReadFundingFact(ctx, req)
}

func (r *Registry) FundingSettlementCalculator(route Route) (FundingSettlementCalculator, error) {
	if route.Market != domain.MarketPerpetualFutures {
		return nil, CapabilityUnsupported("funding_settlement_calculator")
	}
	factory, err := r.factory(route)
	if err != nil {
		return nil, err
	}
	calculatorFactory, ok := factory.(FundingSettlementCalculatorFactory)
	if !ok {
		return nil, CapabilityUnsupported("funding_settlement_calculator")
	}
	calculator, err := calculatorFactory.FundingSettlementCalculator()
	if err != nil {
		return nil, err
	}
	return boundFundingSettlementCalculator{route: route, calculator: calculator}, nil
}

type boundFundingSettlementCalculator struct {
	route      Route
	calculator FundingSettlementCalculator
}

func (c boundFundingSettlementCalculator) CalculateFundingSettlement(ctx context.Context, req FundingSettlementRequest) (FundingSettlementResult, error) {
	req.Route = c.route
	return c.calculator.CalculateFundingSettlement(ctx, req)
}
