package risk

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

type AdapterCapabilityReader struct {
	registry *adapter.Registry
}

func NewAdapterCapabilityReader(registry *adapter.Registry) AdapterCapabilityReader {
	return AdapterCapabilityReader{registry: registry}
}

func (r AdapterCapabilityReader) ReadOrderCapability(ctx context.Context, route RouteKey) (adapter.OrderCapability, error) {
	provider, err := r.registry.OrderCapabilityProvider(adapter.Route{
		VenueID:     route.VenueID,
		Exchange:    domain.Exchange(route.Exchange),
		Environment: domain.Environment(route.Environment),
		Market:      domain.Market(route.Market),
	})
	if err != nil {
		return adapter.OrderCapability{}, err
	}
	return provider.OrderCapability(ctx, adapter.ParsedCredential{})
}

type AdapterSymbolRulesReader struct {
	registry *adapter.Registry
}

func NewAdapterSymbolRulesReader(registry *adapter.Registry) AdapterSymbolRulesReader {
	return AdapterSymbolRulesReader{registry: registry}
}

type AdapterSpotFactsReader struct {
	registry *adapter.Registry
}

func NewAdapterSpotFactsReader(registry *adapter.Registry) AdapterSpotFactsReader {
	return AdapterSpotFactsReader{registry: registry}
}

func (r AdapterSpotFactsReader) ReadSpotRiskFacts(ctx context.Context, req ReviewRequest) (SpotRiskFacts, error) {
	route := adapter.Route{
		VenueID: req.VenueID, Exchange: domain.Exchange(req.Exchange),
		Environment: domain.Environment(req.Environment), Market: domain.Market(req.Market),
	}
	reader, err := r.registry.SpotRiskFactsReader(route)
	if err != nil {
		return SpotRiskFacts{}, err
	}
	snapshot, err := reader.ReadSpotRiskFacts(ctx, adapter.SpotRiskFactsRequest{
		VenueID: req.VenueID, Exchange: route.Exchange, Environment: route.Environment,
		Market: route.Market, Symbol: req.Symbol, Credential: req.Credential,
	})
	if err != nil {
		return SpotRiskFacts{}, err
	}
	openOrders := make([]SpotOpenOrder, 0, len(snapshot.OpenOrders))
	for _, order := range snapshot.OpenOrders {
		openOrders = append(openOrders, SpotOpenOrder{
			Symbol: order.Symbol, Side: order.Side,
			OrigQtyDecimal: order.OrigQtyDecimal, ExecutedQtyDecimal: order.ExecutedQtyDecimal,
		})
	}
	return SpotRiskFacts{
		CapturedAt:            snapshot.ReadAt,
		Metadata:              snapshot.Rule,
		ExchangeFilters:       append([]adapter.SymbolFilter(nil), snapshot.AccountFilters.ExchangeFilters...),
		SymbolFilters:         append([]adapter.SymbolFilter(nil), snapshot.AccountFilters.SymbolFilters...),
		AssetFilters:          append([]adapter.AssetFilter(nil), snapshot.AccountFilters.AssetFilters...),
		ReferencePriceDecimal: snapshot.ReferencePriceDecimal,
		AveragePriceDecimal:   snapshot.AveragePriceDecimal,
		AveragePriceMins:      snapshot.AveragePriceMins,
		OpenOrders:            openOrders,
	}, nil
}

func (r AdapterSymbolRulesReader) ReadSymbolRules(ctx context.Context, req SnapshotRequest) ([]FuturesRiskMetadata, error) {
	reader, err := r.registry.SymbolRulesReader(adapter.Route{
		VenueID:     req.VenueID,
		Exchange:    domain.Exchange(req.Exchange),
		Environment: domain.Environment(req.Environment),
		Market:      domain.Market(req.Market),
	})
	if err != nil {
		return nil, err
	}
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	rules, err := reader.ReadSymbolRules(ctx, adapter.SymbolRulesRequest{
		VenueID:     req.VenueID,
		Exchange:    domain.Exchange(req.Exchange),
		Environment: domain.Environment(req.Environment),
		Market:      domain.Market(req.Market),
		Symbols:     []string{symbol},
	})
	if err != nil {
		return nil, err
	}
	out := make([]FuturesRiskMetadata, 0, len(rules.Symbols))
	for _, rule := range rules.Symbols {
		out = append(out, FuturesRiskMetadata{
			Symbol:      strings.ToUpper(strings.TrimSpace(rule.Symbol)),
			MinQty:      rule.MinQty,
			MinNotional: rule.MinNotional,
			StepSize:    rule.StepSize,
			TickSize:    rule.TickSize,
		})
	}
	return out, nil
}

type VenueWalletStateReader interface {
	GetVenueWalletState(ctx context.Context, venueID, userID int64) (domain.OnlinePortfolioInfo, error)
}

type StrategySessionReader interface {
	GetSession(ctx context.Context, sessionID string, userID int64) (domain.StrategySession, error)
}

type VenueWalletSnapshotReader struct {
	reader VenueWalletStateReader
}

type StrategySessionConfigReader struct {
	reader StrategySessionReader
}

func NewVenueWalletSnapshotReader(reader VenueWalletStateReader) VenueWalletSnapshotReader {
	return VenueWalletSnapshotReader{reader: reader}
}

func NewStrategySessionConfigReader(reader StrategySessionReader) StrategySessionConfigReader {
	return StrategySessionConfigReader{reader: reader}
}

func (r VenueWalletSnapshotReader) ReadSnapshot(ctx context.Context, req SnapshotRequest) (Snapshot, error) {
	info, err := r.reader.GetVenueWalletState(ctx, req.VenueID, req.UserID)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshotFromOnlineInfo(info)
}

func (r StrategySessionConfigReader) ReadSessionConfig(ctx context.Context, req SessionConfigRequest) (SessionConfig, error) {
	sessionID := strings.TrimSpace(req.SessionID)
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	session, err := r.reader.GetSession(ctx, sessionID, req.UserID)
	if err != nil {
		return SessionConfig{}, err
	}
	if strings.TrimSpace(session.SessionID) != sessionID ||
		session.PortfolioID != req.PortfolioID || session.UserID != req.UserID ||
		int32(session.Environment) != req.Environment {
		return SessionConfig{}, fmt.Errorf("session %q does not match request ownership or route", sessionID)
	}

	matches := make([]domain.SessionTargetLeverageFact, 0, 1)
	for _, fact := range session.TargetLeverageFacts {
		if strings.TrimSpace(fact.SessionID) == sessionID &&
			fact.VenueID == req.VenueID && int32(fact.Exchange) == req.Exchange &&
			int32(fact.Environment) == req.Environment && int32(fact.Market) == req.Market &&
			strings.ToUpper(strings.TrimSpace(fact.Symbol)) == symbol {
			matches = append(matches, fact)
		}
	}
	if len(matches) == 0 {
		return SessionConfig{}, fmt.Errorf("session %q has no confirmed leverage fact for target %q", sessionID, symbol)
	}
	if len(matches) > 1 {
		return SessionConfig{}, fmt.Errorf("session %q has ambiguous confirmed leverage facts for target %q", sessionID, symbol)
	}
	if matches[0].ConfirmedLeverage <= 0 {
		return SessionConfig{}, fmt.Errorf("session %q has invalid confirmed leverage for target %q", sessionID, symbol)
	}
	return SessionConfig{Leverage: float64(matches[0].ConfirmedLeverage)}, nil
}

func snapshotFromOnlineInfo(info domain.OnlinePortfolioInfo) (Snapshot, error) {
	out := Snapshot{
		AvailableBalance: info.AvailableBalance,
	}
	if out.AvailableBalance == 0 {
		out.AvailableBalance = info.Futures.AvailableBalance
	}
	if err := info.Spot.Validate(); err != nil {
		return Snapshot{}, fmt.Errorf("invalid canonical Spot wallet: %w", err)
	}
	for _, asset := range info.Spot.Assets {
		available, err := spotRiskDecimalFloat(asset.FreeDecimal)
		if err != nil {
			return Snapshot{}, fmt.Errorf("parse Spot %s free_decimal: %w", asset.Asset, err)
		}
		locked, err := spotRiskDecimalFloat(asset.LockedDecimal)
		if err != nil {
			return Snapshot{}, fmt.Errorf("parse Spot %s locked_decimal: %w", asset.Asset, err)
		}
		out.Balances = append(out.Balances, Balance{
			Asset:            asset.Asset,
			Available:        available,
			Locked:           locked,
			AvailableDecimal: asset.FreeDecimal,
			LockedDecimal:    asset.LockedDecimal,
		})
	}
	for _, pos := range info.Futures.Positions {
		out.Positions = append(out.Positions, Position{
			Symbol:       pos.Symbol,
			PositionSide: pos.PositionSide,
			Qty:          pos.PositionQty,
		})
	}
	for _, item := range info.Futures.RiskMetadata {
		out.FuturesRiskMetadata = append(out.FuturesRiskMetadata, FuturesRiskMetadata{
			Symbol:             item.Symbol,
			ConfiguredLeverage: item.ConfiguredLeverage,
			StepSize:           item.StepSize,
			TickSize:           item.TickSize,
		})
	}
	return out, nil
}

func spotRiskDecimalFloat(raw string) (float64, error) {
	value, err := domain.ParseSpotDecimal(raw)
	if err != nil {
		return 0, err
	}
	display, _ := value.Float64()
	if math.IsInf(display, 0) || math.IsNaN(display) {
		return 0, fmt.Errorf("exact decimal cannot be displayed")
	}
	return display, nil
}

type OpenOrderStore interface {
	ListOpenOrders(ctx context.Context, limit int) ([]lifecycle.OpenOrder, error)
}

type OpenOrderPendingReader struct {
	store OpenOrderStore
	limit int
}

func NewOpenOrderPendingReader(store OpenOrderStore) OpenOrderPendingReader {
	return OpenOrderPendingReader{store: store, limit: 500}
}

func (r OpenOrderPendingReader) HasPendingRoute(ctx context.Context, key PendingRouteKey) (bool, error) {
	limit := r.limit
	if limit <= 0 {
		limit = 500
	}
	orders, err := r.store.ListOpenOrders(ctx, limit)
	if err != nil {
		return false, err
	}
	for _, order := range orders {
		if pendingOrderMatches(order, key) {
			return true, nil
		}
	}
	return false, nil
}

func pendingOrderMatches(order lifecycle.OpenOrder, key PendingRouteKey) bool {
	return order.PortfolioID == key.PortfolioID &&
		order.VenueID == key.VenueID &&
		order.Environment == key.Environment &&
		order.Exchange == key.Exchange &&
		order.Market == key.Market &&
		order.PositionSide == key.PositionSide &&
		strings.EqualFold(strings.TrimSpace(order.Symbol), strings.TrimSpace(key.Symbol))
}
