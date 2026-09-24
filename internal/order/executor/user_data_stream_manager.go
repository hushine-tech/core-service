package executor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
	"github.com/hushine-tech/core-service/internal/logger"
	orderfacts "github.com/hushine-tech/core-service/internal/order"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

type UserDataStreamStore interface {
	lifecycle.UserDataIngestStore
	SaveRecoverySignal(ctx context.Context, signal lifecycle.RecoverySignal) error
	ListPendingRecoverySignals(ctx context.Context, orderID string) ([]lifecycle.RecoverySignal, error)
	ListOpenOrders(ctx context.Context, limit int) ([]lifecycle.OpenOrder, error)
	ListOpenOrdersForRoute(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) ([]lifecycle.OpenOrder, error)
	MarkRecoveryResolved(ctx context.Context, orderID string, state lifecycle.OrderState, resolvedAt time.Time) error
}

type UserDataStreamManagerConfig struct {
	BatchSize              int
	SpotReconnectRepairer  SpotReconnectRepairer
	SpotOrderEventRepairer SpotOrderEventRepairer
	FundingCandidates      income.ReconciliationCandidateSource
	FundingAccount         FundingAccountHandler
	FundingPositions       FundingPositionHandler
	FundingRecovery        FundingProjectionRecovery
	FundingReconnect       func(exchangeadapter.Route)
	FundingError           func(exchangeadapter.Route, error)
	FundingHardGrace       time.Duration
}

type FundingAccountHandler interface {
	HandleAccountEvent(context.Context, income.ReconciliationRoute, exchangeadapter.UserDataEvent) error
}

type FundingPositionHandler interface {
	ApplyFill(context.Context, string, int64, lifecycle.Event) error
}

type FundingProjectionRecovery interface {
	RecoverFundingProjection(context.Context, income.ReconciliationCandidate) error
}

type SpotReconnectRepairRequest struct {
	RunID       string
	PortfolioID int64
	VenueID     int64
	UserID      int64
	SessionID   string
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	TriggeredAt time.Time
}

type SpotReconnectRepairer interface {
	ReconcileSpotReconnect(ctx context.Context, req SpotReconnectRepairRequest) error
}

type SpotOrderEventRepairRequest struct {
	RunID       string
	PortfolioID int64
	VenueID     int64
	UserID      int64
	SessionID   string
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	TriggeredAt time.Time
}

type SpotOrderEventRepairer interface {
	ReconcileSpotOrderEvent(ctx context.Context, req SpotOrderEventRepairRequest) error
}

type UserDataStreamManager struct {
	registry   *exchangeadapter.Registry
	metaGetter RecoveryMetaGetter
	store      UserDataStreamStore
	ingestor   *lifecycle.UserDataIngestor
	router     *AdapterRouter
	recovery   *AdapterRecoveryClient
	cfg        UserDataStreamManagerConfig

	mu             sync.Mutex
	active         map[userDataStreamKey]*activeUserDataStream
	fundingDesired map[userDataStreamKey][]income.ReconciliationCandidate
	nextStreamID   uint64
}

type activeUserDataStream struct {
	cancel                    context.CancelFunc
	funding                   bool
	id                        uint64
	fundingRecoveryMu         sync.Mutex
	recoveredFunding          map[fundingProjectionKey]struct{}
	fundingReconnectCallbacks int
}

type desiredUserDataStream struct {
	order      lifecycle.OpenOrder
	funding    bool
	candidates []income.ReconciliationCandidate
}

type fundingProjectionKey struct {
	sessionID string
	venueID   int64
}

type userDataStreamKey struct {
	portfolioID int64
	venueID     int64
	exchange    int32
	environment int32
	market      int32
}

func NewUserDataStreamManager(registry *exchangeadapter.Registry, metaGetter RecoveryMetaGetter, store UserDataStreamStore, cfg UserDataStreamManagerConfig) *UserDataStreamManager {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 50
	}
	if cfg.FundingHardGrace <= 0 {
		cfg.FundingHardGrace = 24 * time.Hour
	}
	return &UserDataStreamManager{
		registry:       registry,
		metaGetter:     metaGetter,
		store:          store,
		ingestor:       lifecycle.NewUserDataIngestor(store),
		router:         NewAdapterRouter(registry),
		recovery:       NewAdapterRecoveryClient(registry, metaGetter),
		cfg:            cfg,
		active:         make(map[userDataStreamKey]*activeUserDataStream),
		fundingDesired: make(map[userDataStreamKey][]income.ReconciliationCandidate),
	}
}

func (m *UserDataStreamManager) SyncOnce(ctx context.Context) (int, error) {
	orders, err := m.store.ListOpenOrders(ctx, m.cfg.BatchSize)
	if err != nil {
		return 0, err
	}
	desired := make(map[userDataStreamKey]desiredUserDataStream, len(orders))
	for _, order := range orders {
		key := userDataStreamKeyFromOrder(order)
		if key.valid() {
			desired[key] = desiredUserDataStream{order: order}
		}
	}
	if m.cfg.FundingCandidates != nil {
		now := time.Now().UTC()
		candidates, err := m.cfg.FundingCandidates.ListFundingReconciliationCandidates(ctx, now, m.cfg.FundingHardGrace)
		if err != nil {
			return 0, err
		}
		for _, candidate := range candidates {
			if candidate.CompletedAt != nil && !now.Before(candidate.CompletedAt.Add(m.cfg.FundingHardGrace)) {
				continue
			}
			key := userDataStreamKeyFromCandidate(candidate)
			if !key.valid() || candidate.Route.Market != domain.MarketPerpetualFutures || candidate.Route.Environment == domain.EnvironmentBacktest {
				continue
			}
			entry := desired[key]
			if entry.order.PortfolioID == 0 {
				entry.order = openOrderFromFundingCandidate(candidate)
			}
			entry.funding = true
			entry.candidates = append(entry.candidates, candidate)
			desired[key] = entry
		}
	}
	m.replaceFundingDesired(desired)
	m.cancelStale(desired)
	started := 0
	var lastErr error
	for key, route := range desired {
		if active, ok := m.activeStream(key, route.funding); ok {
			if route.funding {
				m.recoverFundingCandidates(ctx, key, active, false, route.order.PortfolioID)
			}
			continue
		}
		stream, req, err := m.resolveDesiredStream(ctx, route)
		if err != nil {
			if isUserDataStreamUnsupported(err) {
				continue
			}
			lastErr = err
			continue
		}
		streamCtx, cancel := context.WithCancel(ctx)
		active, marked := m.markActive(key, cancel, route.funding)
		if !marked {
			cancel()
			continue
		}
		if route.funding {
			recoveryKey := key
			recoveryActive := active
			portfolioID := route.order.PortfolioID
			req.Recover = func(recoveryCtx context.Context) error {
				m.recoverFundingCandidates(recoveryCtx, recoveryKey, recoveryActive, true, portfolioID)
				return nil
			}
		}
		started++
		go m.runStream(streamCtx, key, active, stream, req)
	}
	return started, lastErr
}

func (m *UserDataStreamManager) resolveStream(ctx context.Context, order lifecycle.OpenOrder) (exchangeadapter.UserDataStream, exchangeadapter.UserDataStreamRequest, error) {
	return m.resolveDesiredStream(ctx, desiredUserDataStream{order: order})
}

func (m *UserDataStreamManager) resolveDesiredStream(ctx context.Context, desired desiredUserDataStream) (exchangeadapter.UserDataStream, exchangeadapter.UserDataStreamRequest, error) {
	order := desired.order
	meta, err := resolveRecoveryMeta(
		ctx,
		m.metaGetter,
		order.PortfolioID,
		order.VenueID,
		order.Exchange,
		order.Environment,
		order.Market,
	)
	if err != nil {
		return nil, exchangeadapter.UserDataStreamRequest{}, err
	}
	if err := validateRecoveryOwner(meta, order.UserID); err != nil {
		return nil, exchangeadapter.UserDataStreamRequest{}, err
	}
	route := routeFromMeta(meta)
	credential, err := m.router.ParseCredential(ctx, route, meta)
	if err != nil {
		return nil, exchangeadapter.UserDataStreamRequest{}, err
	}
	stream, err := m.registry.UserDataStream(route)
	if err != nil {
		return nil, exchangeadapter.UserDataStreamRequest{}, err
	}
	req := exchangeadapter.UserDataStreamRequest{
		UserID:      order.UserID,
		PortfolioID: order.PortfolioID,
		VenueID:     order.VenueID,
		Exchange:    route.Exchange,
		Environment: route.Environment,
		Market:      route.Market,
		Credential:  credential,
	}
	if route.Market == domain.MarketSpot {
		if m.cfg.SpotReconnectRepairer != nil {
			req.Recover = func(recoveryCtx context.Context) error {
				return m.cfg.SpotReconnectRepairer.ReconcileSpotReconnect(recoveryCtx, SpotReconnectRepairRequest{
					RunID: uuid.NewString(), PortfolioID: order.PortfolioID, VenueID: req.VenueID, UserID: order.UserID,
					SessionID: order.SessionID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
					TriggeredAt: time.Now().UTC(),
				})
			}
		} else {
			req.Recover = func(recoveryCtx context.Context) error {
				_, err := m.recoverSpotRouteRequest(recoveryCtx, req)
				return err
			}
		}
	}
	return stream, req, nil
}

func (m *UserDataStreamManager) RecoverSpotRoute(ctx context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) ([]domain.SpotRepairIdentity, error) {
	return m.recoverSpotRouteRequest(ctx, exchangeadapter.UserDataStreamRequest{
		PortfolioID: portfolioID, VenueID: venueID, Exchange: exchange, Environment: environment, Market: market,
	})
}

func (m *UserDataStreamManager) recoverSpotRouteRequest(ctx context.Context, req exchangeadapter.UserDataStreamRequest) ([]domain.SpotRepairIdentity, error) {
	orders, err := m.store.ListOpenOrdersForRoute(
		ctx, req.PortfolioID, req.VenueID, int32(req.Exchange), int32(req.Environment), int32(req.Market),
	)
	if err != nil {
		return nil, fmt.Errorf("list Spot orders for reconnect recovery: %w", err)
	}
	identities := make([]domain.SpotRepairIdentity, 0)
	for _, order := range orders {
		repaired, err := m.recoverOrder(ctx, order)
		if err != nil {
			return nil, fmt.Errorf("recover Spot order %s: %w", order.OrderID, err)
		}
		identities = append(identities, repaired...)
	}
	return identities, nil
}

func (m *UserDataStreamManager) recoverOrder(ctx context.Context, order lifecycle.OpenOrder) ([]domain.SpotRepairIdentity, error) {
	state, trades, err := m.recovery.QueryRecoverySnapshot(ctx, order)
	if err != nil {
		return nil, err
	}
	state.Status = strings.ToUpper(strings.TrimSpace(state.Status))
	if pendingMessage := recoveredLifecycleFillPendingMessage(order, state, trades); pendingMessage != "" {
		return nil, fmt.Errorf("%s", pendingMessage)
	}
	signals, err := m.store.ListPendingRecoverySignals(ctx, order.OrderID)
	if err != nil {
		return nil, err
	}
	eventTypes, err := lifecycle.MatchPendingRecoverySignals(signals, order, trades)
	if err != nil {
		return nil, err
	}
	identities := make([]domain.SpotRepairIdentity, 0, len(trades)+1)
	for _, fill := range trades {
		eventType := "fill"
		if classified := eventTypes[fill.ExchangeTradeID]; classified != "" {
			eventType = classified
		}
		event := reconnectLifecycleEvent(order, state, eventType, fill.TradeTime)
		event.ExchangeTradeID = fill.ExchangeTradeID
		event.FillDelta = fill
		if err := lifecycle.ValidateEventRouteFacts(event); err != nil {
			return nil, err
		}
		saved, err := m.store.SaveLifecycleEvent(ctx, event)
		if err != nil {
			return nil, err
		}
		if m.cfg.FundingPositions != nil && m.isFundingDesired(userDataStreamKeyFromOrder(order)) {
			if err := m.cfg.FundingPositions.ApplyFill(ctx, saved.SessionID, saved.VenueID, saved); err != nil {
				m.handleFundingFailure(exchangeadapter.Route{
					VenueID: saved.VenueID, Exchange: domain.Exchange(saved.Exchange), Environment: domain.Environment(saved.Environment), Market: domain.Market(saved.Market),
				}, err, saved.PortfolioID)
			}
		}
		identities = append(identities, domain.SpotRepairIdentity{
			VenueID: order.VenueID, Exchange: domain.Exchange(order.Exchange), Market: domain.Market(order.Market),
			Symbol: state.Symbol, ExchangeOrderID: state.ExchangeOrderID, ExchangeTradeID: fill.ExchangeTradeID,
		})
	}
	eventType := "state"
	if isTerminalReconnectState(state) {
		eventType = "terminal"
	}
	stateEvent := reconnectLifecycleEvent(order, state, eventType, state.UpdatedAt)
	if err := lifecycle.ValidateEventRouteFacts(stateEvent); err != nil {
		return nil, err
	}
	if _, err := m.store.SaveLifecycleEvent(ctx, stateEvent); err != nil {
		return nil, err
	}
	if len(trades) == 0 {
		identities = append(identities, domain.SpotRepairIdentity{
			VenueID: order.VenueID, Exchange: domain.Exchange(order.Exchange), Market: domain.Market(order.Market),
			Symbol: state.Symbol, ExchangeOrderID: state.ExchangeOrderID,
		})
	}
	if eventType == "terminal" {
		if err := m.store.MarkRecoveryResolved(ctx, order.OrderID, state, state.UpdatedAt); err != nil {
			if errors.Is(err, lifecycle.ErrPendingRecoverySignal) {
				return identities, nil
			}
			return nil, err
		}
	}
	return identities, nil
}

func reconnectLifecycleEvent(order lifecycle.OpenOrder, state lifecycle.OrderState, eventType string, occurredAt time.Time) lifecycle.Event {
	return lifecycle.Event{
		SessionID: order.SessionID, PortfolioID: order.PortfolioID, VenueID: order.VenueID,
		Environment: order.Environment, Exchange: order.Exchange, Market: order.Market,
		PositionSide: order.PositionSide, Side: order.Side,
		IntentID: order.IntentID, AttemptID: order.AttemptID, OrderID: order.OrderID,
		ExchangeOrderID: state.ExchangeOrderID,
		EventType:       eventType, EventSource: lifecycle.EventSourceRESTRecovery,
		OrderStatus: state.Status, OrderState: state, OccurredAt: occurredAt,
	}
}

func isTerminalReconnectState(state lifecycle.OrderState) bool {
	switch strings.ToUpper(strings.TrimSpace(state.Status)) {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED", "RECOVERY_EXPIRED", "FORCE_CLOSED":
		return true
	default:
		return false
	}
}

func (m *UserDataStreamManager) runStream(ctx context.Context, key userDataStreamKey, active *activeUserDataStream, stream exchangeadapter.UserDataStream, req exchangeadapter.UserDataStreamRequest) {
	defer m.clearActive(key, active.id)
	if err := stream.Listen(ctx, req, func(eventCtx context.Context, userDataEvent exchangeadapter.UserDataEvent) error {
		active.fundingRecoveryMu.Lock()
		defer active.fundingRecoveryMu.Unlock()
		if !m.isCurrentActive(key, active) {
			return nil
		}
		if userDataEvent.Kind == exchangeadapter.UserDataEventAccountUpdate && userDataEvent.Account != nil {
			if req.Market != domain.MarketPerpetualFutures || m.cfg.FundingAccount == nil || !m.isFundingDesired(key) {
				return nil
			}
			route := income.ReconciliationRoute{
				Route:      exchangeadapter.Route{VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market},
				Credential: req.Credential,
			}
			if err := m.cfg.FundingAccount.HandleAccountEvent(eventCtx, route, userDataEvent); err != nil {
				m.handleFundingFailure(route.Route, err, req.PortfolioID)
			}
			return nil
		}
		if userDataEvent.Kind != exchangeadapter.UserDataEventOrderUpdate || userDataEvent.Order == nil {
			return nil
		}
		event := *userDataEvent.Order
		if req.Market == domain.MarketPerpetualFutures && futuresUserDataEventNeedsRecovery(event) {
			m.recoverPendingFuturesUserDataEvent(eventCtx, req, event)
			return nil
		}
		saved, err := m.ingestor.IngestWithResult(eventCtx, req.VenueID, int32(req.Exchange), int32(req.Market), event)
		if errors.Is(err, lifecycle.ErrOpenOrderNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if req.Market == domain.MarketPerpetualFutures && m.cfg.FundingPositions != nil && m.isFundingDesired(key) &&
			strings.TrimSpace(saved.ExchangeTradeID) != "" && strings.TrimSpace(saved.FillDelta.QtyDecimal) != "" {
			if err := m.cfg.FundingPositions.ApplyFill(eventCtx, saved.SessionID, saved.VenueID, saved); err != nil {
				m.handleFundingFailure(exchangeadapter.Route{
					VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
				}, err, req.PortfolioID)
			}
		}
		if req.Market == domain.MarketSpot && m.cfg.SpotOrderEventRepairer != nil && spotLifecycleEventNeedsWalletRepair(saved) {
			triggeredAt := saved.OccurredAt
			if triggeredAt.IsZero() {
				triggeredAt = time.Now().UTC()
			}
			if repairErr := m.cfg.SpotOrderEventRepairer.ReconcileSpotOrderEvent(eventCtx, SpotOrderEventRepairRequest{
				RunID: uuid.NewString(), PortfolioID: saved.PortfolioID, VenueID: saved.VenueID, UserID: req.UserID,
				SessionID: saved.SessionID, Exchange: domain.Exchange(saved.Exchange), Environment: domain.Environment(saved.Environment),
				Market: domain.Market(saved.Market), TriggeredAt: triggeredAt,
			}); repairErr != nil {
				logger.Error(context.Background(), "system", fmt.Sprintf(
					"Spot order-event wallet repair failed: portfolio_id=%d venue_id=%d session_id=%s err=%v",
					saved.PortfolioID, saved.VenueID, saved.SessionID, repairErr,
				))
			}
		}
		return nil
	}); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		logger.Warn(context.Background(), "system", fmt.Sprintf(
			"order user data stream stopped: portfolio_id=%d venue_id=%d exchange=%d environment=%d market=%d err=%v",
			key.portfolioID,
			key.venueID,
			key.exchange,
			key.environment,
			key.market,
			err,
		))
	}
}

func (m *UserDataStreamManager) handleFundingFailure(route exchangeadapter.Route, err error, portfolioID int64) {
	m.reportFundingFailure(route, err, portfolioID)
	if m.cfg.FundingReconnect != nil {
		m.cfg.FundingReconnect(route)
	}
}

func (m *UserDataStreamManager) reportFundingFailure(route exchangeadapter.Route, err error, portfolioID int64) {
	if m.cfg.FundingError != nil {
		m.cfg.FundingError(route, err)
	} else {
		logger.Error(context.Background(), "system", fmt.Sprintf(
			"Funding reconciliation failed without stopping user data stream: portfolio_id=%d venue_id=%d err=%v",
			portfolioID, route.VenueID, err,
		))
	}
}

func futuresUserDataEventNeedsRecovery(event exchangeadapter.UserDataOrderEvent) bool {
	return strings.TrimSpace(event.LastQuoteQtyDecimal) == "" || strings.TrimSpace(event.CumulativeQuoteQtyDecimal) == ""
}

func (m *UserDataStreamManager) recoverPendingFuturesUserDataEvent(ctx context.Context, req exchangeadapter.UserDataStreamRequest, event exchangeadapter.UserDataOrderEvent) {
	order, err := m.store.ResolveOpenOrderByExchangeRef(
		ctx,
		req.VenueID,
		int32(req.Exchange),
		int32(req.Market),
		strings.ToUpper(strings.TrimSpace(event.Symbol)),
		event.ExchangeOrderID,
		event.ClientOrderID,
	)
	if errors.Is(err, lifecycle.ErrOpenOrderNotFound) {
		return
	}
	if err == nil {
		if event.Liquidation && strings.TrimSpace(event.ExchangeTradeID) != "" {
			err = m.store.SaveRecoverySignal(ctx, lifecycle.RecoverySignal{
				OrderID: order.OrderID, VenueID: order.VenueID, Exchange: order.Exchange, Market: order.Market,
				Symbol: order.Symbol, ExchangeOrderID: order.ExchangeOrderID,
				ExchangeTradeID: strings.TrimSpace(event.ExchangeTradeID), EventType: "liquidation", ExchangeEventTime: event.EventTime,
			})
		}
		if err == nil {
			_, err = m.recoverOrder(ctx, order)
		}
	}
	if err != nil {
		logger.Warn(context.Background(), "system", fmt.Sprintf(
			"Futures user-data REST recovery pending: portfolio_id=%d venue_id=%d exchange=%d environment=%d market=%d symbol=%s exchange_order_id=%s client_order_id=%s exchange_trade_id=%s status=%s err=%v",
			req.PortfolioID,
			req.VenueID,
			req.Exchange,
			req.Environment,
			req.Market,
			strings.ToUpper(strings.TrimSpace(event.Symbol)),
			strings.TrimSpace(event.ExchangeOrderID),
			strings.TrimSpace(event.ClientOrderID),
			strings.TrimSpace(event.ExchangeTradeID),
			strings.ToUpper(strings.TrimSpace(event.OrderStatus)),
			err,
		))
	}
}

func recoveredLifecycleFillPendingMessage(expected lifecycle.OpenOrder, state lifecycle.OrderState, trades []lifecycle.FillDelta) string {
	fills := make([]orderfacts.RecoveryFillFacts, 0, len(trades))
	for _, fill := range trades {
		fills = append(fills, orderfacts.RecoveryFillFacts{
			ExchangeTradeID: fill.ExchangeTradeID, ExchangeOrderID: fill.ExchangeOrderID, Symbol: fill.Symbol, QtyDecimal: fill.QtyDecimal,
			FillPriceDecimal: fill.FillPriceDecimal, FeeDecimal: fill.FeeDecimal,
			QuoteQtyDecimal: fill.QuoteQtyDecimal, FeeAsset: fill.FeeAsset, FeeMissing: fill.FeeMissing, TradeTime: fill.TradeTime,
		})
	}
	if err := orderfacts.ValidateRecoveryCompleteness(orderfacts.RecoveryExpectedFacts{
		ExchangeOrderID: expected.ExchangeOrderID, ClientOrderID: expected.ClientOrderID,
		Symbol: expected.Symbol, Side: expected.Side, OrigQtyDecimal: expected.OrigQtyDecimal,
	}, orderfacts.RecoveryOrderFacts{
		ExchangeOrderID: state.ExchangeOrderID, ClientOrderID: state.ClientOrderID,
		Symbol: state.Symbol, Side: state.Side, Status: state.Status,
		OrigQtyDecimal: state.OrigQtyDecimal, ExecutedQtyDecimal: state.ExecutedQtyDecimal,
		RemainingQtyDecimal: state.RemainingQtyDecimal, AvgPriceDecimal: state.AvgPriceDecimal,
		PriceDecimal: state.PriceDecimal, CumulativeQuoteQtyDecimal: state.CumulativeQuoteQtyDecimal,
	}, fills); err != nil {
		return err.Error()
	}
	return ""
}

func spotLifecycleEventNeedsWalletRepair(event lifecycle.Event) bool {
	switch strings.ToLower(strings.TrimSpace(event.EventType)) {
	case "fill", "terminal", "liquidation":
		return true
	default:
		return false
	}
}

func (m *UserDataStreamManager) activeStream(key userDataStreamKey, funding bool) (*activeUserDataStream, bool) {
	m.mu.Lock()
	active, ok := m.active[key]
	if !ok {
		m.mu.Unlock()
		return nil, false
	}
	upgrade := funding && !active.funding
	m.mu.Unlock()
	if !upgrade {
		return active, true
	}
	m.retireActive(key, active)
	return nil, false
}

func (m *UserDataStreamManager) markActive(key userDataStreamKey, cancel context.CancelFunc, funding bool) (*activeUserDataStream, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.active[key]; ok {
		return nil, false
	}
	m.nextStreamID++
	active := &activeUserDataStream{
		cancel: cancel, funding: funding, id: m.nextStreamID,
		recoveredFunding: make(map[fundingProjectionKey]struct{}),
	}
	m.active[key] = active
	return active, true
}

func (m *UserDataStreamManager) clearActive(key userDataStreamKey, streamID uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if active, ok := m.active[key]; ok && active.id == streamID {
		delete(m.active, key)
	}
}

func (m *UserDataStreamManager) isCurrentActive(key userDataStreamKey, active *activeUserDataStream) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active[key] == active
}

func (m *UserDataStreamManager) retireActive(key userDataStreamKey, active *activeUserDataStream) {
	active.fundingRecoveryMu.Lock()
	defer active.fundingRecoveryMu.Unlock()
	m.mu.Lock()
	if m.active[key] == active {
		delete(m.active, key)
		m.mu.Unlock()
		active.cancel()
		return
	}
	m.mu.Unlock()
}

func (m *UserDataStreamManager) replaceFundingDesired(desired map[userDataStreamKey]desiredUserDataStream) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fundingDesired = make(map[userDataStreamKey][]income.ReconciliationCandidate, len(desired))
	for key, route := range desired {
		if route.funding {
			m.fundingDesired[key] = append([]income.ReconciliationCandidate(nil), route.candidates...)
		}
	}
}

func (m *UserDataStreamManager) isFundingDesired(key userDataStreamKey) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.fundingDesired[key]
	return ok
}

func (m *UserDataStreamManager) fundingCandidates(key userDataStreamKey) ([]income.ReconciliationCandidate, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	candidates, ok := m.fundingDesired[key]
	return append([]income.ReconciliationCandidate(nil), candidates...), ok
}

func (m *UserDataStreamManager) recoverFundingCandidates(ctx context.Context, key userDataStreamKey, active *activeUserDataStream, reconnect bool, portfolioID int64) {
	active.fundingRecoveryMu.Lock()
	defer active.fundingRecoveryMu.Unlock()

	m.mu.Lock()
	current := m.active[key]
	m.mu.Unlock()
	if current != active {
		return
	}

	force := false
	if reconnect {
		force = active.fundingReconnectCallbacks > 0
		active.fundingReconnectCallbacks++
	}
	candidates, desiredNow := m.fundingCandidates(key)
	if !desiredNow {
		return
	}
	attempted := make(map[fundingProjectionKey]struct{}, len(candidates))
	for _, candidate := range candidates {
		projectionKey := fundingProjectionKey{sessionID: strings.TrimSpace(candidate.SessionID), venueID: candidate.Route.VenueID}
		if _, duplicate := attempted[projectionKey]; duplicate {
			continue
		}
		attempted[projectionKey] = struct{}{}
		if _, recovered := active.recoveredFunding[projectionKey]; recovered && !force {
			delete(attempted, projectionKey)
			continue
		}
		if m.cfg.FundingRecovery != nil {
			if err := m.cfg.FundingRecovery.RecoverFundingProjection(ctx, candidate); err != nil {
				delete(active.recoveredFunding, projectionKey)
				m.reportFundingFailure(candidate.Route, err, portfolioID)
				continue
			}
		}
		active.recoveredFunding[projectionKey] = struct{}{}
	}
	if len(attempted) > 0 && m.cfg.FundingReconnect != nil {
		m.cfg.FundingReconnect(candidates[0].Route)
	}
}

func (m *UserDataStreamManager) cancelStale(desired map[userDataStreamKey]desiredUserDataStream) {
	m.mu.Lock()
	stale := make(map[userDataStreamKey]*activeUserDataStream)
	for key, active := range m.active {
		if _, ok := desired[key]; ok {
			continue
		}
		stale[key] = active
	}
	m.mu.Unlock()
	for key, active := range stale {
		m.retireActive(key, active)
	}
}

func userDataStreamKeyFromOrder(order lifecycle.OpenOrder) userDataStreamKey {
	return userDataStreamKey{
		portfolioID: order.PortfolioID,
		venueID:     order.VenueID,
		exchange:    order.Exchange,
		environment: order.Environment,
		market:      order.Market,
	}
}

func userDataStreamKeyFromCandidate(candidate income.ReconciliationCandidate) userDataStreamKey {
	return userDataStreamKey{
		portfolioID: candidate.PortfolioID,
		venueID:     candidate.Route.VenueID,
		exchange:    int32(candidate.Route.Exchange),
		environment: int32(candidate.Route.Environment),
		market:      int32(candidate.Route.Market),
	}
}

func openOrderFromFundingCandidate(candidate income.ReconciliationCandidate) lifecycle.OpenOrder {
	return lifecycle.OpenOrder{
		SessionID: candidate.SessionID, PortfolioID: candidate.PortfolioID, VenueID: candidate.Route.VenueID, UserID: candidate.UserID,
		Exchange: int32(candidate.Route.Exchange), Environment: int32(candidate.Route.Environment), Market: int32(candidate.Route.Market),
	}
}

func (k userDataStreamKey) valid() bool {
	return k.portfolioID > 0 &&
		k.venueID > 0 &&
		k.exchange != 0 &&
		k.environment != int32(domain.EnvironmentBacktest) &&
		k.market != 0
}

func isUserDataStreamUnsupported(err error) bool {
	return errors.Is(err, exchangeadapter.ErrRouteUnsupported) ||
		errors.Is(err, exchangeadapter.ErrCapabilityUnsupported)
}

func firstPositiveInt64(values ...int64) int64 {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}
