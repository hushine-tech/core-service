package executor

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type streamManagerStore struct {
	openOrders []lifecycle.OpenOrder
	saved      []lifecycle.Event
	signals    []lifecycle.RecoverySignal
	savedCh    chan lifecycle.Event
	routeCalls int
	resolved   int
	resolveErr error
	mu         sync.Mutex
}

func (s *streamManagerStore) ListDueOpenOrders(context.Context, int) ([]lifecycle.OpenOrder, error) {
	return append([]lifecycle.OpenOrder(nil), s.openOrders...), nil
}

func (s *streamManagerStore) MarkRecoveryExpired(context.Context, string, time.Time, string) error {
	return nil
}

func (s *streamManagerStore) ListOpenOrders(context.Context, int) ([]lifecycle.OpenOrder, error) {
	return append([]lifecycle.OpenOrder(nil), s.openOrders...), nil
}

func (s *streamManagerStore) ListOpenOrdersForRoute(_ context.Context, portfolioID, venueID int64, exchange, environment, market int32) ([]lifecycle.OpenOrder, error) {
	s.mu.Lock()
	s.routeCalls++
	s.mu.Unlock()
	orders := make([]lifecycle.OpenOrder, 0, len(s.openOrders))
	for _, order := range s.openOrders {
		if order.PortfolioID == portfolioID && order.VenueID == venueID && order.Exchange == exchange &&
			order.Environment == environment && order.Market == market {
			orders = append(orders, order)
		}
	}
	return orders, nil
}

func (s *streamManagerStore) MarkRecoveryResolved(context.Context, string, lifecycle.OrderState, time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.resolveErr != nil {
		return s.resolveErr
	}
	s.resolved++
	return nil
}

func (s *streamManagerStore) SaveRecoverySignal(_ context.Context, signal lifecycle.RecoverySignal) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for index := range s.saved {
		if s.saved[index].OrderID == signal.OrderID && s.saved[index].ExchangeTradeID == signal.ExchangeTradeID {
			s.saved[index].EventType = signal.EventType
			return nil
		}
	}
	s.signals = append(s.signals, signal)
	return nil
}

func (s *streamManagerStore) ListPendingRecoverySignals(_ context.Context, orderID string) ([]lifecycle.RecoverySignal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []lifecycle.RecoverySignal
	for _, signal := range s.signals {
		if signal.OrderID == orderID {
			out = append(out, signal)
		}
	}
	return out, nil
}

func (s *streamManagerStore) ResolveOpenOrderByExchangeRef(_ context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (lifecycle.OpenOrder, error) {
	for _, order := range s.openOrders {
		if order.VenueID != venueID || order.Exchange != exchange || order.Market != market || order.Symbol != symbol {
			continue
		}
		if exchangeOrderID != "" && order.ExchangeOrderID == exchangeOrderID {
			return order, nil
		}
		if clientOrderID != "" && order.ClientOrderID == clientOrderID {
			return order, nil
		}
	}
	return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
}

func (s *streamManagerStore) SaveLifecycleEvent(_ context.Context, event lifecycle.Event) (lifecycle.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for index, signal := range s.signals {
		if signal.OrderID == event.OrderID && signal.ExchangeTradeID == event.ExchangeTradeID {
			event.EventType = signal.EventType
			s.signals = append(s.signals[:index], s.signals[index+1:]...)
			break
		}
	}
	event.EventID = int64(len(s.saved) + 1)
	s.saved = append(s.saved, event)
	if s.savedCh != nil {
		select {
		case s.savedCh <- event:
		default:
		}
	}
	return event, nil
}

type streamManagerMetaGetter struct {
	meta portfoliometa.Meta
	err  error
}

func (g streamManagerMetaGetter) Get(context.Context, int64, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, g.err
}

func (g streamManagerMetaGetter) GetForVenue(context.Context, int64, int64, int32, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, g.err
}

type venueScopedStreamManagerMetaGetter struct {
	current portfoliometa.Meta
	scoped  portfoliometa.Meta
}

func (g venueScopedStreamManagerMetaGetter) Get(context.Context, int64, int32, int32) (portfoliometa.Meta, error) {
	return g.current, nil
}

func (g venueScopedStreamManagerMetaGetter) GetForVenue(context.Context, int64, int64, int32, int32, int32) (portfoliometa.Meta, error) {
	return g.scoped, nil
}

type captureUserDataStream struct {
	started       chan exchangeadapter.UserDataStreamRequest
	handlers      chan func(context.Context, exchangeadapter.UserDataOrderEvent) error
	eventHandlers chan func(context.Context, exchangeadapter.UserDataEvent) error
	stopped       chan struct{}
	mu            sync.Mutex
	calls         int
}

type captureSpotReconnectRepairer struct {
	req SpotReconnectRepairRequest
}

func (r *captureSpotReconnectRepairer) ReconcileSpotReconnect(_ context.Context, req SpotReconnectRepairRequest) error {
	r.req = req
	return nil
}

type captureSpotOrderEventRepairer struct {
	req SpotOrderEventRepairRequest
}

func (r *captureSpotOrderEventRepairer) ReconcileSpotOrderEvent(_ context.Context, req SpotOrderEventRepairRequest) error {
	r.req = req
	return nil
}

func newCaptureUserDataStream() *captureUserDataStream {
	return &captureUserDataStream{
		started:       make(chan exchangeadapter.UserDataStreamRequest, 8),
		handlers:      make(chan func(context.Context, exchangeadapter.UserDataOrderEvent) error, 8),
		eventHandlers: make(chan func(context.Context, exchangeadapter.UserDataEvent) error, 8),
		stopped:       make(chan struct{}, 8),
	}
}

func (s *captureUserDataStream) Listen(ctx context.Context, req exchangeadapter.UserDataStreamRequest, handle func(context.Context, exchangeadapter.UserDataEvent) error) error {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	s.started <- req
	s.eventHandlers <- handle
	s.handlers <- func(eventCtx context.Context, order exchangeadapter.UserDataOrderEvent) error {
		return handle(eventCtx, exchangeadapter.UserDataEvent{
			Kind:      exchangeadapter.UserDataEventOrderUpdate,
			EventTime: order.EventTime,
			Order:     &order,
		})
	}
	<-ctx.Done()
	s.stopped <- struct{}{}
	return ctx.Err()
}

func (s *captureUserDataStream) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type streamManagerFactory struct {
	stream         *captureUserDataStream
	stateReader    exchangeadapter.OrderStateReader
	snapshotReader exchangeadapter.PortfolioSnapshotReader
}

func (f streamManagerFactory) CredentialValidator() (exchangeadapter.CredentialValidator, error) {
	return streamManagerCredentialValidator{}, nil
}

func (f streamManagerFactory) PortfolioSnapshotReader() (exchangeadapter.PortfolioSnapshotReader, error) {
	if f.snapshotReader != nil {
		return f.snapshotReader, nil
	}
	return nil, exchangeadapter.CapabilityUnsupported("portfolio_snapshot_reader")
}

func (f streamManagerFactory) SymbolRulesReader() (exchangeadapter.SymbolRulesReader, error) {
	return nil, exchangeadapter.CapabilityUnsupported("symbol_rules_reader")
}

func (f streamManagerFactory) OrderExecutor() (exchangeadapter.OrderExecutor, error) {
	return nil, exchangeadapter.CapabilityUnsupported("order_executor")
}

func (f streamManagerFactory) OrderCapabilityProvider() (exchangeadapter.OrderCapabilityProvider, error) {
	return nil, exchangeadapter.CapabilityUnsupported("order_capability_provider")
}

func (f streamManagerFactory) OrderStateReader() (exchangeadapter.OrderStateReader, error) {
	if f.stateReader != nil {
		return f.stateReader, nil
	}
	return nil, exchangeadapter.CapabilityUnsupported("order_state_reader")
}

func (f streamManagerFactory) OrderCanceller() (exchangeadapter.OrderCanceller, error) {
	return nil, exchangeadapter.CapabilityUnsupported("order_canceller")
}

func (f streamManagerFactory) UserDataStream() (exchangeadapter.UserDataStream, error) {
	if f.stream == nil {
		return nil, exchangeadapter.CapabilityUnsupported("user_data_stream")
	}
	return f.stream, nil
}

type streamManagerCredentialValidator struct{}

func (streamManagerCredentialValidator) ValidateCredential(_ context.Context, raw json.RawMessage) (exchangeadapter.ParsedCredential, error) {
	var payload map[string]string
	if err := json.Unmarshal(raw, &payload); err != nil {
		return exchangeadapter.ParsedCredential{}, err
	}
	if payload["api_key"] == "" || payload["api_secret"] == "" {
		return exchangeadapter.ParsedCredential{}, errors.New("missing credential")
	}
	return exchangeadapter.ParsedCredential{Raw: raw, Metadata: payload}, nil
}

type streamManagerFundingSource struct {
	candidates []income.ReconciliationCandidate
}

func (s *streamManagerFundingSource) ListFundingReconciliationCandidates(context.Context, time.Time, time.Duration) ([]income.ReconciliationCandidate, error) {
	return append([]income.ReconciliationCandidate(nil), s.candidates...), nil
}

type captureFundingAccountHandler struct {
	called chan income.ReconciliationRoute
	err    error
}

func (h *captureFundingAccountHandler) HandleAccountEvent(_ context.Context, route income.ReconciliationRoute, _ exchangeadapter.UserDataEvent) error {
	h.called <- route
	return h.err
}

type captureFundingPositionHandler struct {
	called chan lifecycle.Event
	mu     sync.Mutex
	errors []error
}

type captureFundingProjectionRecovery struct {
	called chan income.ReconciliationCandidate
	err    error
	mu     sync.Mutex
	errors []error
}

type blockingFundingProjectionRecovery struct {
	projector  *income.PositionProjector
	started    chan struct{}
	release    chan struct{}
	snapshotAt time.Time
}

func (r *blockingFundingProjectionRecovery) RecoverFundingProjection(ctx context.Context, candidate income.ReconciliationCandidate) error {
	r.started <- struct{}{}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.release:
	}
	return r.projector.Recover(ctx, income.ProjectionSeed{
		SessionID: candidate.SessionID, VenueID: candidate.Route.VenueID, SnapshotAt: r.snapshotAt,
		PositionMode: "one_way", MarginMode: "cross",
	})
}

func (r *captureFundingProjectionRecovery) RecoverFundingProjection(_ context.Context, candidate income.ReconciliationCandidate) error {
	r.called <- candidate
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.errors) > 0 {
		err := r.errors[0]
		r.errors = r.errors[1:]
		return err
	}
	return r.err
}

func (h *captureFundingPositionHandler) ApplyFill(_ context.Context, _ string, _ int64, event lifecycle.Event) error {
	h.called <- event
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.errors) == 0 {
		return nil
	}
	err := h.errors[0]
	h.errors = h.errors[1:]
	return err
}

type reconnectStateReader struct{}

func (reconnectStateReader) QueryRecoverySnapshot(context.Context, exchangeadapter.RecoverySnapshotRequest) (exchangeadapter.OrderState, []exchangeadapter.FillDelta, error) {
	price := "50000.00000000"
	return exchangeadapter.OrderState{
			ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT", Side: "BUY", Status: "FILLED",
			OrigQtyDecimal: "1.00000000", ExecutedQtyDecimal: "1.00000000",
			RemainingQtyDecimal: "0.00000000", AvgPriceDecimal: "50000.00000000",
			PriceDecimal: &price, CumulativeQuoteQtyDecimal: "50000.00000000",
			UpdatedAt: time.UnixMilli(1700000000000).UTC(),
		}, []exchangeadapter.FillDelta{{
			ExchangeTradeID: "9001", ExchangeOrderID: "1001", Symbol: "BTCUSDT",
			QtyDecimal: "1.00000000", FillPriceDecimal: "50000.00000000",
			QuoteQtyDecimal: "50000.00000000", FeeDecimal: "0.00001000", FeeAsset: "BNB",
			TradeTime: time.UnixMilli(1700000000000).UTC(),
		}}, nil
}

type pendingEventRecoveryReader struct {
	state       exchangeadapter.OrderState
	trades      []exchangeadapter.FillDelta
	tradeErrors []error
	orderCalls  int
	tradeCalls  int
}

func (r *pendingEventRecoveryReader) QueryRecoverySnapshot(_ context.Context, req exchangeadapter.RecoverySnapshotRequest) (exchangeadapter.OrderState, []exchangeadapter.FillDelta, error) {
	r.orderCalls++
	r.tradeCalls++
	if req.Symbol != "ETHUSDT" || req.ExchangeOrderID != "1001" || req.ClientOrderID != "cid-1" {
		return exchangeadapter.OrderState{}, nil, errors.New("recovery query lost websocket identity")
	}
	if len(r.tradeErrors) >= r.tradeCalls && r.tradeErrors[r.tradeCalls-1] != nil {
		return r.state, nil, r.tradeErrors[r.tradeCalls-1]
	}
	return r.state, append([]exchangeadapter.FillDelta(nil), r.trades...), nil
}

func authoritativePendingEventRecoveryReader() *pendingEventRecoveryReader {
	return &pendingEventRecoveryReader{
		state: exchangeadapter.OrderState{
			ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT", Side: "BUY", Status: "PARTIALLY_FILLED",
			OrigQtyDecimal: "1", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0.8",
			AvgPriceDecimal: "1999.95", CumulativeQuoteQtyDecimal: "399.99",
			UpdatedAt: time.UnixMilli(1700000000000).UTC(),
		},
		trades: []exchangeadapter.FillDelta{{
			ExchangeTradeID: "9001", ExchangeOrderID: "1001", Symbol: "ETHUSDT",
			QtyDecimal: "0.2", FillPriceDecimal: "2000", QuoteQtyDecimal: "399.99",
			FeeDecimal: "0.08", FeeAsset: "USDT", TradeTime: time.UnixMilli(1700000000000).UTC(),
		}},
	}
}

func directPendingFuturesRecoveryFixture(reader *pendingEventRecoveryReader) (*UserDataStreamManager, *streamManagerStore, exchangeadapter.UserDataStreamRequest) {
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry := exchangeadapter.NewRegistry()
	registry.Register(route.Implementation(), streamManagerFactory{stateReader: reader})
	order := lifecycle.OpenOrder{
		SessionID: "sess-1", PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), Side: "BUY", IntentID: "intent-1",
		AttemptID: "attempt-1", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT",
		OrigQtyDecimal: "1",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{})
	return manager, store, exchangeadapter.UserDataStreamRequest{
		PortfolioID: 10, VenueID: 20, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
	}
}

func TestUserDataStreamManagerProvidesRouteRecoveryBeforeSpotReady(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reconnectStateReader{}})
	order := lifecycle.OpenOrder{
		SessionID: "sess-spot", PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
		ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT",
		OrigQtyDecimal: "1.00000000",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{})

	_, req, err := manager.resolveStream(context.Background(), order)
	if err != nil {
		t.Fatal(err)
	}
	if req.Recover == nil {
		t.Fatal("Spot stream request is missing reconnect recovery")
	}
	if err := req.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.saved) != 2 || store.saved[0].EventSource != lifecycle.EventSourceRESTRecovery ||
		store.saved[0].ExchangeTradeID != "9001" || store.saved[1].EventType != "terminal" {
		t.Fatalf("recovery lifecycle = %+v", store.saved)
	}
}

func TestUserDataStreamManagerRejectsCredentialsFromAnotherVenue(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reconnectStateReader{}})
	order := lifecycle.OpenOrder{
		SessionID: "historical-session", PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT",
	}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 21, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "new-venue-key", APISecret: "new-venue-secret", CredentialJSON: `{"api_secret":"new-venue-secret"}`,
	}}, &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}, UserDataStreamManagerConfig{})

	if _, _, err := manager.resolveStream(context.Background(), order); err == nil {
		t.Fatal("historical Venue stream accepted credentials from the current Venue")
	}
}

func TestUserDataStreamManagerUsesVenueScopedCredentialsForHistoricalOrder(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reconnectStateReader{}})
	order := lifecycle.OpenOrder{
		SessionID: "historical-session", PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT",
	}
	manager := NewUserDataStreamManager(registry, venueScopedStreamManagerMetaGetter{
		current: portfoliometa.Meta{
			PortfolioID: 10, VenueID: 21, UserID: 30,
			Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
			APIKey: "new-venue-key", APISecret: "new-venue-secret", CredentialJSON: `{"api_secret":"new-venue-secret"}`,
		},
		scoped: portfoliometa.Meta{
			PortfolioID: 10, VenueID: 20, UserID: 30,
			Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
			APIKey: "historical-key", APISecret: "historical-secret", CredentialJSON: `{"api_secret":"historical-secret"}`,
		},
	}, &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}, UserDataStreamManagerConfig{})

	_, req, err := manager.resolveStream(context.Background(), order)
	if err != nil {
		t.Fatalf("resolve historical Venue stream: %v", err)
	}
	if req.VenueID != 20 || req.Credential.Metadata["api_key"] != "historical-key" {
		t.Fatalf("stream request = %+v, want credentials scoped to Venue 20", req)
	}
}

func TestUserDataStreamManagerRoutesReconnectThroughSpotCoordinator(t *testing.T) {
	stream := newCaptureUserDataStream()
	repairer := &captureSpotReconnectRepairer{}
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reconnectStateReader{}})
	order := lifecycle.OpenOrder{
		SessionID: "sess-spot", PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{SpotReconnectRepairer: repairer})

	_, req, err := manager.resolveStream(context.Background(), order)
	if err != nil {
		t.Fatal(err)
	}
	if err := req.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if repairer.req.PortfolioID != 10 || repairer.req.VenueID != 20 || repairer.req.UserID != 30 ||
		repairer.req.SessionID != "sess-spot" || repairer.req.Market != domain.MarketSpot || repairer.req.RunID == "" {
		t.Fatalf("coordinator reconnect request = %+v", repairer.req)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.saved) != 0 {
		t.Fatalf("manager bypassed coordinator and repaired lifecycle directly: %+v", store.saved)
	}
}

func TestRecoverSpotRouteQueriesEveryOpenOrderForExactRoute(t *testing.T) {
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stateReader: reconnectStateReader{}})
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{
		{SessionID: "sess-spot", PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market), Side: "BUY", IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT", OrigQtyDecimal: "1.00000000"},
		{SessionID: "other", PortfolioID: 11, VenueID: 21, Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market), Side: "BUY", IntentID: "intent-2", AttemptID: "attempt-2", OrderID: "order-2", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT"},
	}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{})

	identities, err := manager.RecoverSpotRoute(context.Background(), 10, 20, route.Exchange, route.Environment, route.Market)
	if err != nil {
		t.Fatal(err)
	}
	if store.routeCalls != 1 {
		t.Fatalf("route-qualified open-order queries = %d, want 1", store.routeCalls)
	}
	if len(identities) != 1 || identities[0].ExchangeTradeID != "9001" {
		t.Fatalf("repaired identities = %+v, want one route-qualified trade", identities)
	}
}

func TestUserDataStreamManagerStartsStreamAndIngestsPartialFill(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	store := &streamManagerStore{
		savedCh: make(chan lifecycle.Event, 1),
		openOrders: []lifecycle.OpenOrder{{
			SessionID:       "sess-1",
			PortfolioID:     10,
			VenueID:         20,
			UserID:          30,
			Environment:     int32(domain.EnvironmentDemo),
			Exchange:        int32(domain.ExchangeBinance),
			Market:          int32(domain.MarketPerpetualFutures),
			PositionSide:    1,
			Side:            "BUY",
			IntentID:        "intent-1",
			AttemptID:       "attempt-1",
			OrderID:         "order-1",
			ExchangeOrderID: "1001",
			ClientOrderID:   "cid-1",
			Symbol:          "ETHUSDT",
		}},
	}
	positions := &captureFundingPositionHandler{called: make(chan lifecycle.Event, 1)}
	fundingSource := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: "sess-1", PortfolioID: 10, UserID: 30,
		Route:     exchangeadapter.Route{VenueID: 20, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market},
		StartedAt: time.Now().Add(-time.Hour),
	}}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID:    10,
		VenueID:        20,
		UserID:         30,
		Environment:    int32(domain.EnvironmentDemo),
		Exchange:       int32(domain.ExchangeBinance),
		Market:         int32(domain.MarketPerpetualFutures),
		APIKey:         "key",
		APISecret:      "secret",
		CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{BatchSize: 50, FundingCandidates: fundingSource, FundingPositions: positions})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, err := manager.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if started != 1 {
		t.Fatalf("started streams = %d, want 1", started)
	}
	req := <-stream.started
	if req.PortfolioID != 10 || req.VenueID != 20 || req.Credential.Metadata["api_key"] != "key" {
		t.Fatalf("unexpected stream request: %+v", req)
	}
	handle := <-stream.handlers
	if err := handle(ctx, exchangeadapter.UserDataOrderEvent{
		EventSource:                 "websocket",
		EventTime:                   time.UnixMilli(1700000000000).UTC(),
		Symbol:                      "ETHUSDT",
		ClientOrderID:               "cid-1",
		ExchangeOrderID:             "1001",
		ExchangeTradeID:             "9001",
		Side:                        "BUY",
		OrderStatus:                 "PARTIALLY_FILLED",
		ExecutionType:               "TRADE",
		LastFilledQtyDecimal:        "0.2",
		LastFilledPriceDecimal:      "2000",
		LastQuoteQtyDecimal:         "400",
		AccumulatedFilledQtyDecimal: "0.2",
		CumulativeQuoteQtyDecimal:   "400",
		OrigQtyDecimal:              "1",
		RemainingQtyDecimal:         "0.8",
		FeeDecimal:                  "0.08",
		FeeAsset:                    "USDT",
	}); err != nil {
		t.Fatalf("handle event: %v", err)
	}

	select {
	case event := <-store.savedCh:
		if event.EventSource != lifecycle.EventSourceWebsocket || event.EventType != "fill" || event.ExchangeTradeID != "9001" {
			t.Fatalf("unexpected lifecycle event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for lifecycle event")
	}
	select {
	case event := <-positions.called:
		if event.EventID == 0 || event.ExchangeTradeID != "9001" {
			t.Fatalf("projected lifecycle event = %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("saved Futures fill was not forwarded to position projection")
	}
}

func TestUserDataStreamManagerImmediatelyRecoversFuturesEventWithoutQuoteFacts(t *testing.T) {
	stream := newCaptureUserDataStream()
	reader := authoritativePendingEventRecoveryReader()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reader})
	order := lifecycle.OpenOrder{
		SessionID: "sess-1", PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), Side: "BUY", IntentID: "intent-1",
		AttemptID: "attempt-1", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("SyncOnce started=%d err=%v", started, err)
	}
	<-stream.started
	handle := <-stream.handlers
	if err := handle(ctx, futuresEventWithoutQuoteFacts()); err != nil {
		t.Fatalf("handle official Futures event: %v", err)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if reader.orderCalls != 1 || reader.tradeCalls != 1 {
		t.Fatalf("REST recovery calls = order:%d trades:%d, want 1 each", reader.orderCalls, reader.tradeCalls)
	}
	if len(store.saved) != 2 || store.saved[0].EventSource != lifecycle.EventSourceRESTRecovery ||
		store.saved[0].FillDelta.QuoteQtyDecimal != "399.99" ||
		store.saved[1].OrderState.CumulativeQuoteQtyDecimal != "399.99" {
		t.Fatalf("saved lifecycle = %+v, want only authoritative REST facts", store.saved)
	}
	if calls := stream.Calls(); calls != 1 {
		t.Fatalf("stream calls = %d, want no reconnect", calls)
	}
}

func TestUserDataStreamManagerPreservesMatchedFuturesLiquidationAndADLEventTypeAfterRESTRecovery(t *testing.T) {
	for _, reason := range []string{"AUTO_CLOSE", "ADL"} {
		t.Run(reason, func(t *testing.T) {
			reader := authoritativePendingEventRecoveryReader()
			manager, store, request := directPendingFuturesRecoveryFixture(reader)
			event := futuresEventWithoutQuoteFacts()
			if reason == "ADL" {
				event = actualADLFuturesEvent(t)
			} else {
				event.Liquidation = true
				event.LiquidationReason = reason
				event.ExecutionType = "CALCULATED"
			}

			manager.recoverPendingFuturesUserDataEvent(context.Background(), request, event)

			store.mu.Lock()
			defer store.mu.Unlock()
			if len(store.saved) != 2 || store.saved[0].ExchangeTradeID != "9001" || store.saved[0].EventType != "liquidation" {
				t.Fatalf("saved lifecycle = %+v, want matched authoritative liquidation fill", store.saved)
			}
			if store.saved[0].EventSource != lifecycle.EventSourceRESTRecovery || store.saved[0].FillDelta.QuoteQtyDecimal != "399.99" {
				t.Fatalf("liquidation facts = %+v, want raw REST recovery facts", store.saved[0])
			}
		})
	}
}

func actualADLFuturesEvent(t *testing.T) exchangeadapter.UserDataOrderEvent {
	t.Helper()
	return exchangeadapter.UserDataOrderEvent{
		EventSource: "websocket", EventTime: time.UnixMilli(1700000000000).UTC(), Symbol: "ETHUSDT",
		ClientOrderID: "adl-1700000000", ExchangeOrderID: "1001", ExchangeTradeID: "9001",
		Side: "BUY", PositionSide: "BOTH", OrderType: "ADL", TimeInForce: "GTC",
		OrderStatus: "FILLED", ExecutionType: "CALCULATED", LastFilledQtyDecimal: "0.2",
		LastFilledPriceDecimal: "2000", AccumulatedFilledQtyDecimal: "0.2", OrigQtyDecimal: "1",
		RemainingQtyDecimal: "0.8", FeeDecimal: "0.08", FeeAsset: "USDT", ReduceOnly: true,
		Liquidation: true, LiquidationReason: "ADL",
	}
}

func TestForcedEventClassificationSurvivesRESTFailureAndScannerReconstruction(t *testing.T) {
	reader := authoritativePendingEventRecoveryReader()
	reader.tradeErrors = []error{errors.New("temporary REST failure"), nil}
	manager, store, request := directPendingFuturesRecoveryFixture(reader)
	event := futuresEventWithoutQuoteFacts()
	event.Liquidation = true
	event.LiquidationReason = "AUTO_CLOSE"
	event.ExecutionType = "CALCULATED"

	manager.recoverPendingFuturesUserDataEvent(context.Background(), request, event)
	if len(store.saved) != 0 || len(store.signals) != 1 {
		t.Fatalf("failed immediate recovery state events=%+v signals=%+v, want one durable unconsumed classification", store.saved, store.signals)
	}

	restartedScanner := lifecycle.NewScanner(store, manager.recovery, lifecycle.ScannerConfig{})
	written, err := restartedScanner.ScanOnce(context.Background(), time.UnixMilli(1700000100000).UTC())
	if err != nil {
		t.Fatalf("reconstructed scanner: %v", err)
	}
	if written != 1 || len(store.saved) != 1 || store.saved[0].EventType != "liquidation" || store.saved[0].ExchangeTradeID != "9001" {
		t.Fatalf("restarted recovery written=%d events=%+v", written, store.saved)
	}
	if len(store.signals) != 0 {
		t.Fatalf("classification signal was not deleted after matching lifecycle save: %+v", store.signals)
	}
}

func TestUserDataStreamManagerKeepsRecoveryPendingWhenSignalHasNoMatchingFill(t *testing.T) {
	reader := authoritativePendingEventRecoveryReader()
	reader.trades[0].ExchangeTradeID = "9002"
	manager, store, _ := directPendingFuturesRecoveryFixture(reader)
	store.signals = append(store.signals, lifecycle.RecoverySignal{
		OrderID: "order-1", VenueID: 20, Exchange: 1, Market: 2, Symbol: "ETHUSDT",
		ExchangeOrderID: "1001", ExchangeTradeID: "9001", EventType: "liquidation",
		ExchangeEventTime: time.UnixMilli(1700000000000).UTC(),
	})

	_, err := manager.recoverOrder(context.Background(), store.openOrders[0])
	if err == nil {
		t.Fatal("recovery with unmatched pending signal succeeded")
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.saved) != 0 || store.resolved != 0 || len(store.signals) != 1 {
		t.Fatalf("unmatched signal settled authority: events=%+v resolved=%d signals=%+v", store.saved, store.resolved, store.signals)
	}
}

func TestUserDataStreamManagerTreatsLateSignalResolutionGuardAsRecoverable(t *testing.T) {
	manager, store, _ := directPendingFuturesRecoveryFixture(authoritativePendingEventRecoveryReader())
	store.resolveErr = lifecycle.ErrPendingRecoverySignal

	identities, err := manager.recoverOrder(context.Background(), store.openOrders[0])
	if err != nil {
		t.Fatalf("recoverOrder: %v", err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(identities) != 1 || len(store.saved) != 2 || store.resolved != 0 {
		t.Fatalf("identities=%+v events=%+v resolved=%d, want durable unrelated facts without false resolution", identities, store.saved, store.resolved)
	}
}

func TestUserDataStreamManagerDoesNotPersistIncompleteRESTRecoveryFacts(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*pendingEventRecoveryReader)
	}{
		{
			name: "missing raw order cumulative quote",
			mutate: func(reader *pendingEventRecoveryReader) {
				reader.state.CumulativeQuoteQtyDecimal = ""
			},
		},
		{
			name: "missing raw trade quote",
			mutate: func(reader *pendingEventRecoveryReader) {
				reader.trades[0].QuoteQtyDecimal = ""
			},
		},
		{
			name: "trade quote does not match raw cumulative quote",
			mutate: func(reader *pendingEventRecoveryReader) {
				reader.trades[0].QuoteQtyDecimal = "399.98"
			},
		},
		{
			name: "nonzero trade fee is missing its asset",
			mutate: func(reader *pendingEventRecoveryReader) {
				reader.trades[0].FeeAsset = ""
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newCaptureUserDataStream()
			reader := authoritativePendingEventRecoveryReader()
			tt.mutate(reader)
			registry := exchangeadapter.NewRegistry()
			route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
			registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reader})
			store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{{
				SessionID: "sess-1", PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
				Exchange: int32(route.Exchange), Market: int32(route.Market), Side: "BUY", IntentID: "intent-1",
				AttemptID: "attempt-1", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT",
			}}}
			manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
				PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
				Exchange: int32(route.Exchange), Market: int32(route.Market), APIKey: "key", APISecret: "secret",
			}}, store, UserDataStreamManagerConfig{})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
				t.Fatalf("SyncOnce started=%d err=%v", started, err)
			}
			<-stream.started
			handle := <-stream.handlers
			if err := handle(ctx, futuresEventWithoutQuoteFacts()); err != nil {
				t.Fatalf("handle incomplete recovery returned stream-fatal error: %v", err)
			}
			store.mu.Lock()
			defer store.mu.Unlock()
			if reader.orderCalls != 1 || reader.tradeCalls != 1 {
				t.Fatalf("REST recovery calls = order:%d trades:%d, want 1 each", reader.orderCalls, reader.tradeCalls)
			}
			if len(store.saved) != 0 || store.resolved != 0 {
				t.Fatalf("incomplete recovery persisted authority: saved=%+v resolved=%d", store.saved, store.resolved)
			}
			if calls := stream.Calls(); calls != 1 {
				t.Fatalf("stream calls = %d, want no reconnect", calls)
			}
		})
	}
}

func TestUserDataStreamManagerKeepsFuturesStreamAndOrderRetryableWhenImmediateRecoveryFails(t *testing.T) {
	stream := newCaptureUserDataStream()
	reader := authoritativePendingEventRecoveryReader()
	reader.tradeErrors = []error{errors.New("temporary userTrades failure"), nil}
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream, stateReader: reader})
	order := lifecycle.OpenOrder{
		SessionID: "sess-1", PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), Side: "BUY", IntentID: "intent-1",
		AttemptID: "attempt-1", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(route.Environment),
		Exchange: int32(route.Exchange), Market: int32(route.Market), APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("SyncOnce started=%d err=%v", started, err)
	}
	<-stream.started
	handle := <-stream.handlers
	event := futuresEventWithoutQuoteFacts()
	event.Liquidation = true
	event.LiquidationReason = "ADL"
	event.ExecutionType = "CALCULATED"
	if err := handle(ctx, event); err != nil {
		t.Fatalf("first handle returned stream-fatal error: %v", err)
	}
	store.mu.Lock()
	if len(store.saved) != 0 || store.resolved != 0 {
		t.Fatalf("failed recovery persisted facts: saved=%+v resolved=%d", store.saved, store.resolved)
	}
	store.mu.Unlock()
	if calls := stream.Calls(); calls != 1 {
		t.Fatalf("stream calls after recovery failure = %d, want 1", calls)
	}

	if err := handle(ctx, event); err != nil {
		t.Fatalf("retry handle: %v", err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if reader.tradeCalls != 2 || len(store.saved) != 2 || store.saved[0].EventType != "liquidation" {
		t.Fatalf("later retry did not recover order: trade_calls=%d saved=%+v", reader.tradeCalls, store.saved)
	}
}

func futuresEventWithoutQuoteFacts() exchangeadapter.UserDataOrderEvent {
	return exchangeadapter.UserDataOrderEvent{
		EventSource: "websocket", EventTime: time.UnixMilli(1700000000000).UTC(), Symbol: "ETHUSDT",
		ClientOrderID: "cid-1", ExchangeOrderID: "1001", ExchangeTradeID: "9001", Side: "BUY",
		OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE", LastFilledQtyDecimal: "0.2",
		LastFilledPriceDecimal: "2000", AccumulatedFilledQtyDecimal: "0.2", OrigQtyDecimal: "1",
		RemainingQtyDecimal: "0.8", FeeDecimal: "0.08", FeeAsset: "USDT",
	}
}

func TestUserDataStreamManagerRepairsAuthoritativeSpotWalletAfterFill(t *testing.T) {
	stream := newCaptureUserDataStream()
	repairer := &captureSpotOrderEventRepairer{}
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	store := &streamManagerStore{
		savedCh: make(chan lifecycle.Event, 1),
		openOrders: []lifecycle.OpenOrder{{
			SessionID: "spot-session", PortfolioID: 10, VenueID: 20, UserID: 30,
			Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
			Side: "BUY", IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
			ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT",
		}},
	}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{BatchSize: 50, SpotOrderEventRepairer: repairer})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("SyncOnce started=%d err=%v", started, err)
	}
	<-stream.started
	handle := <-stream.handlers
	if err := handle(ctx, exchangeadapter.UserDataOrderEvent{
		EventTime: time.UnixMilli(1700000000000).UTC(), Symbol: "BTCUSDT", ClientOrderID: "cid-1",
		ExchangeOrderID: "1001", ExchangeTradeID: "0", Side: "BUY", OrderStatus: "FILLED", ExecutionType: "TRADE",
		LastFilledQtyDecimal: "0.01000000", LastFilledPriceDecimal: "50000.00000000", LastQuoteQtyDecimal: "500.00000000",
		AccumulatedFilledQtyDecimal: "0.01000000", CumulativeQuoteQtyDecimal: "500.00000000",
		OrigQtyDecimal: "0.01000000", RemainingQtyDecimal: "0.00000000",
		FeeDecimal: "0.00100000", FeeAsset: "BNB",
	}); err != nil {
		t.Fatalf("handle Spot fill: %v", err)
	}
	if repairer.req.RunID == "" || repairer.req.PortfolioID != 10 || repairer.req.VenueID != 20 || repairer.req.UserID != 30 ||
		repairer.req.SessionID != "spot-session" || repairer.req.Exchange != route.Exchange ||
		repairer.req.Environment != route.Environment || repairer.req.Market != route.Market {
		t.Fatalf("Spot order-event repair request = %+v", repairer.req)
	}
}

func TestUserDataStreamManagerDeduplicatesActiveVenueStream(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{
		{PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures), ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT", Side: "BUY"},
		{PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures), ExchangeOrderID: "1002", ClientOrderID: "cid-2", Symbol: "ETHUSDT", Side: "BUY"},
	}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(domain.EnvironmentDemo),
		Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketPerpetualFutures),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started, err := manager.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("first SyncOnce: %v", err)
	}
	if started != 1 {
		t.Fatalf("first started = %d, want 1", started)
	}
	<-stream.started
	<-stream.handlers
	started, err = manager.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("second SyncOnce: %v", err)
	}
	if started != 0 {
		t.Fatalf("second started = %d, want 0", started)
	}
	if calls := stream.Calls(); calls != 1 {
		t.Fatalf("stream calls = %d, want 1", calls)
	}
}

func TestUserDataStreamManagerSkipsUnsupportedStreamCapability(t *testing.T) {
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{Exchange: domain.ExchangeOKX, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{})
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{
		{PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(domain.EnvironmentDemo), Exchange: int32(domain.ExchangeOKX), Market: int32(domain.MarketPerpetualFutures), ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT", Side: "BUY"},
	}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30, Environment: int32(domain.EnvironmentDemo),
		Exchange: int32(domain.ExchangeOKX), Market: int32(domain.MarketPerpetualFutures),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, store, UserDataStreamManagerConfig{})

	started, err := manager.SyncOnce(context.Background())
	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if started != 0 {
		t.Fatalf("started = %d, want 0", started)
	}
}

func TestUserDataStreamManagerStartsFundingRouteWithoutOpenOrdersAndRoutesCanonicalAccountEvent(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 20, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: "funding-session", PortfolioID: 10, UserID: 30, Route: route, StartedAt: time.Now().Add(-time.Hour),
	}}}
	handler := &captureFundingAccountHandler{called: make(chan income.ReconciliationRoute, 1)}
	recovery := &captureFundingProjectionRecovery{called: make(chan income.ReconciliationCandidate, 1)}
	reconnects := make(chan exchangeadapter.Route, 1)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 10, VenueID: 20, UserID: 30,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret", CredentialJSON: `{"api_secret":"secret"}`,
	}}, &streamManagerStore{}, UserDataStreamManagerConfig{
		FundingCandidates: source,
		FundingAccount:    handler,
		FundingRecovery:   recovery,
		FundingReconnect:  func(got exchangeadapter.Route) { reconnects <- got },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started, err := manager.SyncOnce(ctx)
	if err != nil || started != 1 {
		t.Fatalf("started=%d err=%v", started, err)
	}
	req := <-stream.started
	if req.Recover == nil {
		t.Fatal("Futures Funding stream has no reconnect reconciliation hook")
	}
	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if got := <-recovery.called; got.SessionID != "funding-session" || got.Route != route {
		t.Fatalf("projection recovery candidate = %+v", got)
	}
	if got := <-reconnects; got != route {
		t.Fatalf("reconnect route = %+v", got)
	}
	handle := <-stream.eventHandlers
	eventTime := time.Now().UTC()
	if err := handle(ctx, exchangeadapter.UserDataEvent{
		Kind: exchangeadapter.UserDataEventAccountUpdate, EventTime: eventTime, TransactionTime: eventTime,
		Account: &exchangeadapter.UserDataAccountEvent{Reason: "FUNDING_FEE"},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-handler.called:
		if got.Route != route || len(got.Credential.Raw) == 0 {
			t.Fatalf("Funding Account route = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("canonical Account event was not routed")
	}
}

func TestUserDataStreamManagerReconnectRecoversEveryFundingSessionOnSharedVenueStream(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 206, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	completedAt := time.Now().UTC().Add(-time.Minute)
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{
		{SessionID: "recently-completed", PortfolioID: 106, UserID: 306, Route: route, StartedAt: completedAt.Add(-time.Hour), CompletedAt: &completedAt},
		{SessionID: "active", PortfolioID: 106, UserID: 306, Route: route, StartedAt: completedAt.Add(time.Second)},
	}}
	recovery := &captureFundingProjectionRecovery{called: make(chan income.ReconciliationCandidate, 3)}
	reconnects := make(chan exchangeadapter.Route, 2)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 106, VenueID: route.VenueID, UserID: 306,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, &streamManagerStore{}, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery,
		FundingReconnect: func(got exchangeadapter.Route) { reconnects <- got },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial sync started=%d err=%v", started, err)
	}
	req := <-stream.started
	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	for index, wantSessionID := range []string{"recently-completed", "active"} {
		select {
		case got := <-recovery.called:
			if got.SessionID != wantSessionID {
				t.Fatalf("projection recovery %d session = %q, want %q", index, got.SessionID, wantSessionID)
			}
		case <-time.After(time.Second):
			t.Fatalf("projection recovery %d for session %q did not run", index, wantSessionID)
		}
	}
	select {
	case got := <-recovery.called:
		t.Fatalf("duplicate projection recovery ran: %+v", got)
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case got := <-reconnects:
		if got != route {
			t.Fatalf("reconnect route = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("Funding reconciliation was not triggered")
	}
	select {
	case got := <-reconnects:
		t.Fatalf("Funding reconciliation was triggered more than once: %+v", got)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestUserDataStreamManagerSyncRecoversNewFundingSessionWithoutRestartingStream(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 207, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{
		{SessionID: "first", PortfolioID: 107, UserID: 307, Route: route, StartedAt: time.Now().UTC().Add(-time.Hour)},
	}}
	recovery := &captureFundingProjectionRecovery{called: make(chan income.ReconciliationCandidate, 4)}
	reconnects := make(chan exchangeadapter.Route, 4)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 107, VenueID: route.VenueID, UserID: 307,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, &streamManagerStore{}, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery,
		FundingReconnect: func(got exchangeadapter.Route) { reconnects <- got },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial sync started=%d err=%v", started, err)
	}
	req := <-stream.started
	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if got := <-recovery.called; got.SessionID != "first" {
		t.Fatalf("initial projection recovery = %+v", got)
	}
	<-reconnects

	source.candidates = append(source.candidates, income.ReconciliationCandidate{
		SessionID: "second", PortfolioID: 107, UserID: 307, Route: route, StartedAt: time.Now().UTC(),
	})
	if started, err := manager.SyncOnce(ctx); err != nil || started != 0 {
		t.Fatalf("active-route sync started=%d err=%v", started, err)
	}
	select {
	case got := <-recovery.called:
		if got.SessionID != "second" {
			t.Fatalf("active-route projection recovery = %+v, want only new session", got)
		}
	case <-time.After(time.Second):
		t.Fatal("new Funding session was not recovered on the active stream")
	}
	select {
	case got := <-recovery.called:
		t.Fatalf("existing projection was reset during active-route sync: %+v", got)
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case got := <-reconnects:
		if got != route {
			t.Fatalf("reconnect route = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("new Funding session did not trigger reconciliation")
	}
	if got := stream.Calls(); got != 1 {
		t.Fatalf("shared stream calls = %d, want 1", got)
	}
}

func TestUserDataStreamManagerSyncRetriesOnlyProjectionThatFailedReconnectRecovery(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 208, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{
		{SessionID: "retry-after-reconnect", PortfolioID: 108, UserID: 308, Route: route, StartedAt: time.Now().UTC().Add(-2 * time.Hour)},
		{SessionID: "healthy-peer", PortfolioID: 108, UserID: 308, Route: route, StartedAt: time.Now().UTC().Add(-time.Hour)},
	}}
	reconnectFailure := errors.New("reconnect snapshot unavailable")
	recovery := &captureFundingProjectionRecovery{
		called: make(chan income.ReconciliationCandidate, 6),
		errors: []error{nil, nil, reconnectFailure, nil, nil},
	}
	reconnects := make(chan exchangeadapter.Route, 4)
	alerts := make(chan error, 1)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 108, VenueID: route.VenueID, UserID: 308,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, &streamManagerStore{}, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery,
		FundingReconnect: func(got exchangeadapter.Route) { reconnects <- got },
		FundingError:     func(_ exchangeadapter.Route, err error) { alerts <- err },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial sync started=%d err=%v", started, err)
	}
	req := <-stream.started
	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	for _, wantSessionID := range []string{"retry-after-reconnect", "healthy-peer"} {
		if got := <-recovery.called; got.SessionID != wantSessionID {
			t.Fatalf("initial recovery session = %q, want %q", got.SessionID, wantSessionID)
		}
	}
	<-reconnects

	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	for _, wantSessionID := range []string{"retry-after-reconnect", "healthy-peer"} {
		if got := <-recovery.called; got.SessionID != wantSessionID {
			t.Fatalf("reconnect recovery session = %q, want %q", got.SessionID, wantSessionID)
		}
	}
	if err := <-alerts; !errors.Is(err, reconnectFailure) {
		t.Fatalf("reconnect recovery alert = %v", err)
	}
	<-reconnects

	if started, err := manager.SyncOnce(ctx); err != nil || started != 0 {
		t.Fatalf("retry sync started=%d err=%v", started, err)
	}
	select {
	case got := <-recovery.called:
		if got.SessionID != "retry-after-reconnect" {
			t.Fatalf("retry sync recovered %q, want failed session only", got.SessionID)
		}
	case <-time.After(time.Second):
		t.Fatal("failed reconnect projection was not retried by the next sync")
	}
	select {
	case got := <-recovery.called:
		t.Fatalf("retry sync reset healthy projection: %+v", got)
	case <-time.After(20 * time.Millisecond):
	}
	<-reconnects
	if got := stream.Calls(); got != 1 {
		t.Fatalf("shared stream calls = %d, want 1", got)
	}
}

func TestUserDataStreamManagerFundingRecoveryGatesFillUntilProjectionInstall(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 209, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	eventAt := time.UnixMilli(1700000001000).UTC()
	order := lifecycle.OpenOrder{
		SessionID: "gated-fill", PortfolioID: 109, VenueID: route.VenueID, UserID: 309,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "gated-order", ExchangeOrderID: "2009", ClientOrderID: "gated-client", Symbol: "BTCUSDT",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}, savedCh: make(chan lifecycle.Event, 2)}
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{
		{SessionID: order.SessionID, PortfolioID: order.PortfolioID, UserID: order.UserID, Route: route, StartedAt: eventAt.Add(-time.Hour)},
	}}
	projector := income.NewPositionProjector()
	recovery := &blockingFundingProjectionRecovery{
		projector: projector, started: make(chan struct{}, 1), release: make(chan struct{}), snapshotAt: eventAt.Add(-time.Minute),
	}
	defer func() {
		select {
		case <-recovery.release:
		default:
			close(recovery.release)
		}
	}()
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: order.PortfolioID, VenueID: route.VenueID, UserID: order.UserID,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery, FundingPositions: projector,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial sync started=%d err=%v", started, err)
	}
	req := <-stream.started
	handle := <-stream.eventHandlers
	recovered := make(chan error, 1)
	go func() { recovered <- req.Recover(ctx) }()
	<-recovery.started
	handled := make(chan error, 1)
	go func() {
		handled <- handle(ctx, exchangeadapter.UserDataEvent{
			Kind: exchangeadapter.UserDataEventOrderUpdate, EventTime: eventAt,
			Order: &exchangeadapter.UserDataOrderEvent{
				EventSource: "websocket", EventTime: eventAt, Symbol: order.Symbol, ClientOrderID: order.ClientOrderID,
				ExchangeOrderID: order.ExchangeOrderID, ExchangeTradeID: "gated-trade", Side: order.Side,
				OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE", LastFilledQtyDecimal: "0.2",
				LastFilledPriceDecimal: "100", LastQuoteQtyDecimal: "20", AccumulatedFilledQtyDecimal: "0.2",
				CumulativeQuoteQtyDecimal: "20", OrigQtyDecimal: "1", RemainingQtyDecimal: "0.8",
				FeeDecimal: "0", FeeAsset: "USDT",
			},
		})
	}()
	select {
	case saved := <-store.savedCh:
		close(recovery.release)
		t.Fatalf("fill crossed projection recovery gate before install: %+v", saved)
	case err := <-handled:
		close(recovery.release)
		t.Fatalf("fill handler completed before projection install: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(recovery.release)
	if err := <-recovered; err != nil {
		t.Fatalf("projection recovery: %v", err)
	}
	if err := <-handled; err != nil {
		t.Fatalf("handle gated fill: %v", err)
	}
	saved := <-store.savedCh
	if saved.ExchangeTradeID != "gated-trade" {
		t.Fatalf("saved fill = %+v", saved)
	}
	legs, err := projector.LegsAt(ctx, order.SessionID, route.VenueID, order.Symbol, eventAt)
	if err != nil {
		t.Fatalf("projected gated fill: %v", err)
	}
	if len(legs) != 1 || legs[0].SignedQtyDecimal != "0.2" {
		t.Fatalf("projected legs = %+v, want one 0.2 fill", legs)
	}
	select {
	case duplicate := <-store.savedCh:
		t.Fatalf("gated fill was persisted more than once: %+v", duplicate)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestUserDataStreamManagerFundingRecoveryGatesAccountEventUntilProjectionInstall(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 210, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	eventAt := time.UnixMilli(1700000002000).UTC()
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{
		{SessionID: "gated-account", PortfolioID: 110, UserID: 310, Route: route, StartedAt: eventAt.Add(-time.Hour)},
	}}
	projector := income.NewPositionProjector()
	recovery := &blockingFundingProjectionRecovery{
		projector: projector, started: make(chan struct{}, 1), release: make(chan struct{}), snapshotAt: eventAt.Add(-time.Minute),
	}
	defer func() {
		select {
		case <-recovery.release:
		default:
			close(recovery.release)
		}
	}()
	account := &captureFundingAccountHandler{called: make(chan income.ReconciliationRoute, 2)}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 110, VenueID: route.VenueID, UserID: 310,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, &streamManagerStore{}, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery, FundingAccount: account,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial sync started=%d err=%v", started, err)
	}
	req := <-stream.started
	handle := <-stream.eventHandlers
	recovered := make(chan error, 1)
	go func() { recovered <- req.Recover(ctx) }()
	<-recovery.started
	handled := make(chan error, 1)
	go func() {
		handled <- handle(ctx, exchangeadapter.UserDataEvent{
			Kind: exchangeadapter.UserDataEventAccountUpdate, EventTime: eventAt, TransactionTime: eventAt,
			Account: &exchangeadapter.UserDataAccountEvent{Reason: "FUNDING_FEE"},
		})
	}()
	select {
	case got := <-account.called:
		close(recovery.release)
		t.Fatalf("Account event crossed projection recovery gate before install: %+v", got)
	case err := <-handled:
		close(recovery.release)
		t.Fatalf("Account handler completed before projection install: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(recovery.release)
	if err := <-recovered; err != nil {
		t.Fatalf("projection recovery: %v", err)
	}
	if err := <-handled; err != nil {
		t.Fatalf("handle gated Account event: %v", err)
	}
	select {
	case got := <-account.called:
		if got.Route != route {
			t.Fatalf("Account route = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("Account event was not handled after projection install")
	}
	select {
	case duplicate := <-account.called:
		t.Fatalf("Account event was handled more than once: %+v", duplicate)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestUserDataStreamManagerDiscardsEventFromReplacedStream(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 211, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	order := lifecycle.OpenOrder{
		SessionID: "replacement", PortfolioID: 111, VenueID: route.VenueID, UserID: 311,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "replacement-order", ExchangeOrderID: "2011", ClientOrderID: "replacement-client", Symbol: "ETHUSDT",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}, savedCh: make(chan lifecycle.Event, 2)}
	source := &streamManagerFundingSource{}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: order.PortfolioID, VenueID: route.VenueID, UserID: order.UserID,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{FundingCandidates: source})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("order-only sync started=%d err=%v", started, err)
	}
	<-stream.started
	oldHandle := <-stream.eventHandlers
	source.candidates = []income.ReconciliationCandidate{
		{SessionID: order.SessionID, PortfolioID: order.PortfolioID, UserID: order.UserID, Route: route, StartedAt: time.Now().UTC().Add(-time.Hour)},
	}
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("Funding upgrade sync started=%d err=%v", started, err)
	}
	<-stream.started
	newHandle := <-stream.eventHandlers

	eventAt := time.UnixMilli(1700000003000).UTC()
	event := exchangeadapter.UserDataEvent{
		Kind: exchangeadapter.UserDataEventOrderUpdate, EventTime: eventAt,
		Order: &exchangeadapter.UserDataOrderEvent{
			EventSource: "websocket", EventTime: eventAt, Symbol: order.Symbol, ClientOrderID: order.ClientOrderID,
			ExchangeOrderID: order.ExchangeOrderID, ExchangeTradeID: "replacement-trade", Side: order.Side,
			OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE", LastFilledQtyDecimal: "0.1",
			LastFilledPriceDecimal: "100", LastQuoteQtyDecimal: "10", AccumulatedFilledQtyDecimal: "0.1",
			CumulativeQuoteQtyDecimal: "10", OrigQtyDecimal: "1", RemainingQtyDecimal: "0.9",
			FeeDecimal: "0", FeeAsset: "USDT",
		},
	}
	if err := oldHandle(ctx, event); err != nil {
		t.Fatalf("stale stream event: %v", err)
	}
	select {
	case saved := <-store.savedCh:
		t.Fatalf("replaced stream persisted an event: %+v", saved)
	case <-time.After(20 * time.Millisecond):
	}
	if err := newHandle(ctx, event); err != nil {
		t.Fatalf("current stream event: %v", err)
	}
	select {
	case saved := <-store.savedCh:
		if saved.ExchangeTradeID != "replacement-trade" {
			t.Fatalf("current stream saved event = %+v", saved)
		}
	case <-time.After(time.Second):
		t.Fatal("current stream did not persist event")
	}
}

func TestUserDataStreamManagerFundingFailureDoesNotStopSharedOrderStream(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 201, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	order := lifecycle.OpenOrder{
		SessionID: "shared-session", PortfolioID: 101, VenueID: route.VenueID, UserID: 301,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "order-1", ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}, savedCh: make(chan lifecycle.Event, 1)}
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: order.SessionID, PortfolioID: order.PortfolioID, UserID: order.UserID, Route: route, StartedAt: time.Now().Add(-time.Hour),
	}}}
	handler := &captureFundingAccountHandler{called: make(chan income.ReconciliationRoute, 1), err: errors.New("projection unavailable")}
	retries := make(chan exchangeadapter.Route, 1)
	alerts := make(chan error, 1)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: order.PortfolioID, VenueID: route.VenueID, UserID: order.UserID,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingAccount: handler,
		FundingReconnect: func(got exchangeadapter.Route) { retries <- got },
		FundingError:     func(_ exchangeadapter.Route, err error) { alerts <- err },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("SyncOnce started=%d err=%v", started, err)
	}
	<-stream.started
	handle := <-stream.eventHandlers
	accountAt := time.UnixMilli(1700000000000).UTC()
	if err := handle(ctx, exchangeadapter.UserDataEvent{
		Kind: exchangeadapter.UserDataEventAccountUpdate, EventTime: accountAt, TransactionTime: accountAt,
		Account: &exchangeadapter.UserDataAccountEvent{Reason: "FUNDING_FEE"},
	}); err != nil {
		t.Fatalf("Funding failure escaped shared stream handler: %v", err)
	}
	if got := <-retries; got != route {
		t.Fatalf("retry route = %+v", got)
	}
	if err := <-alerts; err == nil || err.Error() != "projection unavailable" {
		t.Fatalf("Funding alert = %v", err)
	}
	orderAt := accountAt.Add(time.Second)
	if err := handle(ctx, exchangeadapter.UserDataEvent{Kind: exchangeadapter.UserDataEventOrderUpdate, EventTime: orderAt, Order: &exchangeadapter.UserDataOrderEvent{
		EventSource: "websocket", EventTime: orderAt, Symbol: "BTCUSDT", ClientOrderID: "cid-1", ExchangeOrderID: "1001",
		ExchangeTradeID: "9001", Side: "BUY", OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE",
		LastFilledQtyDecimal: "0.1", LastFilledPriceDecimal: "100", LastQuoteQtyDecimal: "10",
		AccumulatedFilledQtyDecimal: "0.1", CumulativeQuoteQtyDecimal: "10", OrigQtyDecimal: "1", RemainingQtyDecimal: "0.9",
		FeeDecimal: "0", FeeAsset: "USDT",
	}}); err != nil {
		t.Fatalf("order event after Funding failure: %v", err)
	}
	select {
	case saved := <-store.savedCh:
		if saved.ExchangeTradeID != "9001" {
			t.Fatalf("saved order event = %+v", saved)
		}
	case <-time.After(time.Second):
		t.Fatal("order event was not processed after Funding failure")
	}
	if got := stream.Calls(); got != 1 {
		t.Fatalf("shared stream calls = %d, want 1", got)
	}
}

func TestUserDataStreamManagerFundingPositionFailureDoesNotStopSharedOrderStream(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 204, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	order := lifecycle.OpenOrder{
		SessionID: "shared-fill-session", PortfolioID: 104, VenueID: route.VenueID, UserID: 304,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "order-fill", ExchangeOrderID: "1004", ClientOrderID: "cid-4", Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}, savedCh: make(chan lifecycle.Event, 2)}
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: order.SessionID, PortfolioID: order.PortfolioID, UserID: order.UserID, Route: route, StartedAt: time.Now().Add(-time.Hour),
	}}}
	positions := &captureFundingPositionHandler{
		called: make(chan lifecycle.Event, 2),
		errors: []error{errors.New("position projector unavailable"), nil},
	}
	retries := make(chan exchangeadapter.Route, 1)
	alerts := make(chan error, 1)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: order.PortfolioID, VenueID: route.VenueID, UserID: order.UserID,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingPositions: positions,
		FundingReconnect: func(got exchangeadapter.Route) { retries <- got },
		FundingError:     func(_ exchangeadapter.Route, err error) { alerts <- err },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("SyncOnce started=%d err=%v", started, err)
	}
	<-stream.started
	handle := <-stream.eventHandlers
	fill := func(tradeID, status, lastQty, accumulatedQty string, at time.Time) exchangeadapter.UserDataEvent {
		return exchangeadapter.UserDataEvent{Kind: exchangeadapter.UserDataEventOrderUpdate, EventTime: at, Order: &exchangeadapter.UserDataOrderEvent{
			EventSource: "websocket", EventTime: at, Symbol: order.Symbol, ClientOrderID: order.ClientOrderID, ExchangeOrderID: order.ExchangeOrderID,
			ExchangeTradeID: tradeID, Side: order.Side, OrderStatus: status, ExecutionType: "TRADE",
			LastFilledQtyDecimal: lastQty, LastFilledPriceDecimal: "100", LastQuoteQtyDecimal: "10",
			AccumulatedFilledQtyDecimal: accumulatedQty, CumulativeQuoteQtyDecimal: "20", OrigQtyDecimal: "1", RemainingQtyDecimal: "0.8",
			FeeDecimal: "0", FeeAsset: "USDT",
		}}
	}
	firstAt := time.UnixMilli(1700000000000).UTC()
	if err := handle(ctx, fill("trade-first", "PARTIALLY_FILLED", "0.1", "0.1", firstAt)); err != nil {
		t.Fatalf("projector failure escaped shared stream handler: %v", err)
	}
	if got := <-retries; got != route {
		t.Fatalf("retry route = %+v", got)
	}
	if err := <-alerts; err == nil || err.Error() != "position projector unavailable" {
		t.Fatalf("Funding position alert = %v", err)
	}
	if err := handle(ctx, fill("trade-second", "PARTIALLY_FILLED", "0.1", "0.2", firstAt.Add(time.Second))); err != nil {
		t.Fatalf("order event after projector failure: %v", err)
	}
	firstSaved := <-store.savedCh
	secondSaved := <-store.savedCh
	if firstSaved.ExchangeTradeID != "trade-first" || secondSaved.ExchangeTradeID != "trade-second" {
		t.Fatalf("durable lifecycle events = %+v, %+v", firstSaved, secondSaved)
	}
	firstProjected := <-positions.called
	secondProjected := <-positions.called
	if firstProjected.ExchangeTradeID != "trade-first" || secondProjected.ExchangeTradeID != "trade-second" {
		t.Fatalf("projected events = %+v, %+v", firstProjected, secondProjected)
	}
	if got := stream.Calls(); got != 1 {
		t.Fatalf("shared stream calls = %d, want 1", got)
	}
}

func TestUserDataStreamManagerFundingReconnectFailureDoesNotBlockSharedStreamReady(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 203, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: "recover-failure", PortfolioID: 103, UserID: 303, Route: route, StartedAt: time.Now().Add(-time.Hour),
	}}}
	recovery := &captureFundingProjectionRecovery{called: make(chan income.ReconciliationCandidate, 1), err: errors.New("snapshot unavailable")}
	retries := make(chan exchangeadapter.Route, 1)
	alerts := make(chan error, 1)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 103, VenueID: route.VenueID, UserID: 303, Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, &streamManagerStore{}, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery,
		FundingReconnect: func(got exchangeadapter.Route) { retries <- got },
		FundingError:     func(_ exchangeadapter.Route, err error) { alerts <- err },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("SyncOnce started=%d err=%v", started, err)
	}
	req := <-stream.started
	if err := req.Recover(ctx); err != nil {
		t.Fatalf("Funding recovery failure blocked shared stream: %v", err)
	}
	if got := <-retries; got != route {
		t.Fatalf("retry route = %+v", got)
	}
	if err := <-alerts; err == nil || err.Error() != "snapshot unavailable" {
		t.Fatalf("Funding recovery alert = %v", err)
	}
}

func TestUserDataStreamManagerHardGraceReleasesFundingNeedButPreservesOpenOrderNeed(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 202, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	hardGrace := 24 * time.Hour
	completed := time.Now().UTC().Add(-hardGrace - time.Minute)
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: "expired", PortfolioID: 102, UserID: 302, Route: route, StartedAt: completed.Add(-time.Hour), CompletedAt: &completed,
		PendingCount: 1, PendingSettlementKeys: []string{"unresolved"},
	}}}
	store := &streamManagerStore{}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 102, VenueID: route.VenueID, UserID: 302, Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{FundingCandidates: source, FundingHardGrace: hardGrace})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 0 {
		t.Fatalf("expired Funding-only sync started=%d err=%v", started, err)
	}

	store.openOrders = []lifecycle.OpenOrder{{
		SessionID: "order-session", PortfolioID: 102, VenueID: route.VenueID, UserID: 302,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "open", Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}}
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("expired Funding with open order started=%d err=%v", started, err)
	}
	<-stream.started
	if manager.isFundingDesired(userDataStreamKeyFromCandidate(source.candidates[0])) {
		t.Fatal("hard-expired reconciliation kept Funding behavior enabled on order stream")
	}
}

func TestUserDataStreamManagerDesiredRoutesAreUnionAndStopOnlyAfterBothNeedsDisappear(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 21, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	order := lifecycle.OpenOrder{
		SessionID: "terminal-order-session", PortfolioID: 11, VenueID: route.VenueID, UserID: 31,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "open-order", Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: "active-funding-session", PortfolioID: 11, UserID: 31, Route: route, StartedAt: time.Now().Add(-time.Hour),
	}}}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 11, VenueID: route.VenueID, UserID: 31,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{FundingCandidates: source})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial start=%d err=%v", started, err)
	}
	<-stream.started

	source.candidates = nil
	if started, err := manager.SyncOnce(ctx); err != nil || started != 0 {
		t.Fatalf("open-order-only sync=%d err=%v", started, err)
	}
	select {
	case <-stream.stopped:
		t.Fatal("stream stopped while terminal Session still had an open order")
	case <-time.After(20 * time.Millisecond):
	}

	store.openOrders = nil
	if started, err := manager.SyncOnce(ctx); err != nil || started != 0 {
		t.Fatalf("empty desired sync=%d err=%v", started, err)
	}
	select {
	case <-stream.stopped:
	case <-time.After(time.Second):
		t.Fatal("stale route stream was not canceled")
	}
}

func TestUserDataStreamManagerReconnectSkipsFundingRecoveryAfterFundingNeedExpires(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 205, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	order := lifecycle.OpenOrder{
		SessionID: "retained-order-session", PortfolioID: 105, VenueID: route.VenueID, UserID: 305,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "retained-order", Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}
	store := &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}
	source := &streamManagerFundingSource{candidates: []income.ReconciliationCandidate{{
		SessionID: "funding-session", PortfolioID: order.PortfolioID, UserID: order.UserID, Route: route, StartedAt: time.Now().Add(-time.Hour),
	}}}
	recovery := &captureFundingProjectionRecovery{called: make(chan income.ReconciliationCandidate, 2)}
	reconnects := make(chan exchangeadapter.Route, 2)
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: order.PortfolioID, VenueID: route.VenueID, UserID: order.UserID,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, store, UserDataStreamManagerConfig{
		FundingCandidates: source, FundingRecovery: recovery,
		FundingReconnect: func(got exchangeadapter.Route) { reconnects <- got },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if started, err := manager.SyncOnce(ctx); err != nil || started != 1 {
		t.Fatalf("initial sync started=%d err=%v", started, err)
	}
	req := <-stream.started
	if req.Recover == nil {
		t.Fatal("Funding route has no reconnect recovery hook")
	}
	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if got := <-recovery.called; got.SessionID != "funding-session" {
		t.Fatalf("initial recovery candidate = %+v", got)
	}
	<-reconnects

	source.candidates = nil
	if started, err := manager.SyncOnce(ctx); err != nil || started != 0 {
		t.Fatalf("order-retained sync started=%d err=%v", started, err)
	}
	if err := req.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-recovery.called:
		t.Fatalf("stale Funding recovery ran after need expired: %+v", got)
	case got := <-reconnects:
		t.Fatalf("stale Funding retry ran after need expired: %+v", got)
	case <-time.After(25 * time.Millisecond):
	}
	if got := stream.Calls(); got != 1 {
		t.Fatalf("retained route stream calls = %d, want 1", got)
	}
}

func TestUserDataStreamManagerSpotAccountEventsNeverEnterFunding(t *testing.T) {
	stream := newCaptureUserDataStream()
	registry := exchangeadapter.NewRegistry()
	route := exchangeadapter.Route{VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	registry.Register(route.Implementation(), streamManagerFactory{stream: stream})
	order := lifecycle.OpenOrder{
		SessionID: "spot-session", PortfolioID: 12, VenueID: route.VenueID, UserID: 32,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		Side: "BUY", OrderID: "spot-order", Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}
	handler := &captureFundingAccountHandler{called: make(chan income.ReconciliationRoute, 1)}
	manager := NewUserDataStreamManager(registry, streamManagerMetaGetter{meta: portfoliometa.Meta{
		PortfolioID: 12, VenueID: route.VenueID, UserID: 32,
		Environment: int32(route.Environment), Exchange: int32(route.Exchange), Market: int32(route.Market),
		APIKey: "key", APISecret: "secret",
	}}, &streamManagerStore{openOrders: []lifecycle.OpenOrder{order}}, UserDataStreamManagerConfig{FundingAccount: handler})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := manager.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	<-stream.started
	handle := <-stream.eventHandlers
	if err := handle(ctx, exchangeadapter.UserDataEvent{
		Kind: exchangeadapter.UserDataEventAccountUpdate, EventTime: time.Now(),
		Account: &exchangeadapter.UserDataAccountEvent{Reason: "FUNDING_FEE"},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-handler.called:
		t.Fatal("Spot Account event entered Funding reconciliation")
	case <-time.After(20 * time.Millisecond):
	}
}
