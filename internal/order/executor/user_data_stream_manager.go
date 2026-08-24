package executor

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/logger"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

type UserDataStreamStore interface {
	lifecycle.UserDataIngestStore
	ListOpenOrders(ctx context.Context, limit int) ([]lifecycle.OpenOrder, error)
	ListOpenOrdersForRoute(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) ([]lifecycle.OpenOrder, error)
	MarkRecoveryResolved(ctx context.Context, orderID string, state lifecycle.OrderState, resolvedAt time.Time) error
}

type UserDataStreamManagerConfig struct {
	BatchSize              int
	SpotReconnectRepairer  SpotReconnectRepairer
	SpotOrderEventRepairer SpotOrderEventRepairer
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

	mu     sync.Mutex
	active map[userDataStreamKey]context.CancelFunc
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
	return &UserDataStreamManager{
		registry:   registry,
		metaGetter: metaGetter,
		store:      store,
		ingestor:   lifecycle.NewUserDataIngestor(store),
		router:     NewAdapterRouter(registry),
		recovery:   NewAdapterRecoveryClient(registry, metaGetter),
		cfg:        cfg,
		active:     make(map[userDataStreamKey]context.CancelFunc),
	}
}

func (m *UserDataStreamManager) SyncOnce(ctx context.Context) (int, error) {
	orders, err := m.store.ListOpenOrders(ctx, m.cfg.BatchSize)
	if err != nil {
		return 0, err
	}
	started := 0
	var lastErr error
	for _, order := range orders {
		key := userDataStreamKeyFromOrder(order)
		if !key.valid() || m.isActive(key) {
			continue
		}
		stream, req, err := m.resolveStream(ctx, order)
		if err != nil {
			if isUserDataStreamUnsupported(err) {
				continue
			}
			lastErr = err
			continue
		}
		streamCtx, cancel := context.WithCancel(ctx)
		if !m.markActive(key, cancel) {
			cancel()
			continue
		}
		started++
		go m.runStream(streamCtx, key, stream, req)
	}
	return started, lastErr
}

func (m *UserDataStreamManager) resolveStream(ctx context.Context, order lifecycle.OpenOrder) (exchangeadapter.UserDataStream, exchangeadapter.UserDataStreamRequest, error) {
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
	route := routeFromMeta(meta)
	credential, err := m.router.parseCredential(ctx, route, meta)
	if err != nil {
		return nil, exchangeadapter.UserDataStreamRequest{}, err
	}
	stream, err := m.registry.UserDataStream(route)
	if err != nil {
		return nil, exchangeadapter.UserDataStreamRequest{}, err
	}
	req := exchangeadapter.UserDataStreamRequest{
		UserID:      meta.UserID,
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
					RunID: uuid.NewString(), PortfolioID: order.PortfolioID, VenueID: req.VenueID, UserID: meta.UserID,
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
	state, err := m.recovery.QueryOrder(ctx, order)
	if err != nil {
		return nil, err
	}
	state.ExchangeOrderID = firstNonEmptyString(state.ExchangeOrderID, order.ExchangeOrderID)
	state.ClientOrderID = firstNonEmptyString(state.ClientOrderID, order.ClientOrderID)
	state.Symbol = firstNonEmptyString(state.Symbol, order.Symbol)
	state.Status = strings.ToUpper(strings.TrimSpace(state.Status))
	if state.UpdatedAt.IsZero() {
		state.UpdatedAt = time.Now().UTC()
	}
	tradeOrder := order
	tradeOrder.ExchangeOrderID = state.ExchangeOrderID
	tradeOrder.ClientOrderID = state.ClientOrderID
	tradeOrder.Symbol = state.Symbol
	trades, err := m.recovery.QueryTrades(ctx, tradeOrder)
	if err != nil {
		return nil, err
	}
	if pendingMessage := recoveredLifecycleFillPendingMessage(state, trades); pendingMessage != "" {
		return nil, fmt.Errorf("%s", pendingMessage)
	}
	identities := make([]domain.SpotRepairIdentity, 0, len(trades)+1)
	for _, fill := range trades {
		if fill.TradeTime.IsZero() {
			fill.TradeTime = state.UpdatedAt
		}
		event := reconnectLifecycleEvent(order, state, "fill", fill.TradeTime)
		event.ExchangeTradeID = fill.ExchangeTradeID
		event.FillDelta = fill
		if err := lifecycle.ValidateEventRouteFacts(event); err != nil {
			return nil, err
		}
		if _, err := m.store.SaveLifecycleEvent(ctx, event); err != nil {
			return nil, err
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
		ExchangeOrderID: firstNonEmptyString(state.ExchangeOrderID, order.ExchangeOrderID),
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

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func (m *UserDataStreamManager) runStream(ctx context.Context, key userDataStreamKey, stream exchangeadapter.UserDataStream, req exchangeadapter.UserDataStreamRequest) {
	defer m.clearActive(key)
	if err := stream.Listen(ctx, req, func(eventCtx context.Context, event exchangeadapter.UserDataOrderEvent) error {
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
		_, err = m.recoverOrder(ctx, order)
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

func recoveredLifecycleFillPendingMessage(state lifecycle.OrderState, trades []lifecycle.FillDelta) string {
	orig, err := recoveredExactDecimal(state.OrigQtyDecimal, "original quantity")
	if err != nil || orig.Sign() <= 0 {
		return "order recovery pending: invalid exact original quantity"
	}
	executed, err := recoveredExactDecimal(state.ExecutedQtyDecimal, "executed quantity")
	if err != nil || executed.Cmp(orig) > 0 {
		return "order recovery pending: invalid exact executed quantity"
	}
	remaining, err := recoveredExactDecimal(state.RemainingQtyDecimal, "remaining quantity")
	if err != nil || new(big.Rat).Add(executed, remaining).Cmp(orig) != 0 {
		return "order recovery pending: inconsistent exact remaining quantity"
	}
	avgPrice, err := recoveredExactDecimal(state.AvgPriceDecimal, "average price")
	if err != nil || (executed.Sign() > 0 && avgPrice.Sign() <= 0) {
		return "order recovery pending: invalid exact average price"
	}
	cumulativeQuote, err := recoveredExactDecimal(state.CumulativeQuoteQtyDecimal, "cumulative quote quantity")
	if err != nil || (executed.Sign() > 0 && cumulativeQuote.Sign() <= 0) {
		return "order recovery pending: invalid exact cumulative quote quantity"
	}
	if state.PriceDecimal != nil {
		if _, err := recoveredExactDecimal(*state.PriceDecimal, "order price"); err != nil {
			return "order recovery pending: invalid exact order price"
		}
	}
	if executed.Sign() == 0 {
		return ""
	}
	totalQty := new(big.Rat)
	totalQuote := new(big.Rat)
	for _, fill := range trades {
		if strings.TrimSpace(fill.ExchangeTradeID) == "" {
			return "order recovery pending: exchange trade identity missing"
		}
		qty, err := recoveredExactDecimal(fill.QtyDecimal, "trade quantity")
		if err != nil || qty.Sign() <= 0 {
			return "order recovery pending: invalid exact trade quantity"
		}
		price, err := recoveredExactDecimal(fill.FillPriceDecimal, "trade price")
		if err != nil || price.Sign() <= 0 {
			return "order recovery pending: invalid exact trade price"
		}
		quote, err := recoveredExactDecimal(fill.QuoteQtyDecimal, "trade quote quantity")
		if err != nil || quote.Sign() <= 0 {
			return "order recovery pending: invalid exact trade quote quantity"
		}
		fee, err := recoveredExactDecimal(fill.FeeDecimal, "trade fee")
		if err != nil || fill.FeeMissing {
			return "order recovery pending: invalid exact trade fee"
		}
		if fee.Sign() > 0 && strings.TrimSpace(fill.FeeAsset) == "" {
			return "order recovery pending: trade fee asset missing"
		}
		totalQty.Add(totalQty, qty)
		totalQuote.Add(totalQuote, quote)
	}
	if totalQty.Cmp(executed) != 0 {
		return fmt.Sprintf("order trades inconsistent: executed_qty=%s trade_qty=%s", executed.RatString(), totalQty.RatString())
	}
	if totalQuote.Cmp(cumulativeQuote) != 0 {
		return fmt.Sprintf("order trades inconsistent: cumulative_quote=%s trade_quote=%s", cumulativeQuote.RatString(), totalQuote.RatString())
	}
	return ""
}

func recoveredExactDecimal(raw, label string) (*big.Rat, error) {
	exact, err := orderrisk.CanonicalUnsignedDecimal(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", label, err)
	}
	value, ok := new(big.Rat).SetString(exact)
	if !ok {
		return nil, fmt.Errorf("invalid %s", label)
	}
	return value, nil
}

func spotLifecycleEventNeedsWalletRepair(event lifecycle.Event) bool {
	switch strings.ToLower(strings.TrimSpace(event.EventType)) {
	case "fill", "terminal", "liquidation":
		return true
	default:
		return false
	}
}

func (m *UserDataStreamManager) isActive(key userDataStreamKey) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.active[key]
	return ok
}

func (m *UserDataStreamManager) markActive(key userDataStreamKey, cancel context.CancelFunc) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.active[key]; ok {
		return false
	}
	m.active[key] = cancel
	return true
}

func (m *UserDataStreamManager) clearActive(key userDataStreamKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, key)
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
