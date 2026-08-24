package risk

import (
	"context"
	"math"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type DefaultGateConfig struct {
	CapabilityReader    CapabilityReader
	SnapshotReader      SnapshotReader
	PendingReader       PendingReader
	SymbolRulesReader   SymbolRulesReader
	SpotFactsReader     SpotFactsReader
	SessionConfigReader SessionConfigReader
	Now                 func() time.Time
}

type DefaultGate struct {
	capabilityReader    CapabilityReader
	snapshotReader      SnapshotReader
	pendingReader       PendingReader
	symbolRulesReader   SymbolRulesReader
	spotFactsReader     SpotFactsReader
	sessionConfigReader SessionConfigReader
	now                 func() time.Time
}

func NewDefaultGate(cfg DefaultGateConfig) *DefaultGate {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &DefaultGate{
		capabilityReader:    cfg.CapabilityReader,
		snapshotReader:      cfg.SnapshotReader,
		pendingReader:       cfg.PendingReader,
		symbolRulesReader:   cfg.SymbolRulesReader,
		spotFactsReader:     cfg.SpotFactsReader,
		sessionConfigReader: cfg.SessionConfigReader,
		now:                 now,
	}
}

func (g *DefaultGate) Review(ctx context.Context, req ReviewRequest) (Decision, error) {
	reviewedAt := g.reviewedAt()
	if req.PortfolioID <= 0 || req.VenueID <= 0 {
		return reject(reviewedAt, "INVALID_ROUTE", "portfolio_id and venue_id are required"), nil
	}
	req.Symbol = strings.ToUpper(strings.TrimSpace(req.Symbol))
	req.Side = strings.ToUpper(strings.TrimSpace(req.Side))
	req.OrderType = strings.ToUpper(strings.TrimSpace(req.OrderType))
	req.TimeInForce = strings.ToUpper(strings.TrimSpace(req.TimeInForce))
	if req.OrderType == "" {
		if req.PriceDecimal != nil {
			req.OrderType = "LIMIT"
		} else {
			req.OrderType = "MARKET"
		}
	}
	if req.OrderType == "LIMIT" && req.TimeInForce == "" {
		req.TimeInForce = "GTC"
	}

	if g.pendingReader != nil {
		pending, err := g.pendingReader.HasPendingRoute(ctx, pendingKey(req))
		if err != nil {
			return Decision{}, err
		}
		if pending {
			return reject(reviewedAt, "ROUTE_PENDING_EXECUTION", "route has pending execution"), nil
		}
	}

	if g.capabilityReader != nil {
		capability, err := g.capabilityReader.ReadOrderCapability(ctx, routeKey(req))
		if err != nil {
			return Decision{}, err
		}
		if violation := validateCapability(req, capability); violation.Code != "" {
			return rejectViolation(reviewedAt, violation), nil
		}
	}

	snapshot := Snapshot{}
	if g.snapshotReader != nil {
		var err error
		snapshot, err = g.snapshotReader.ReadSnapshot(ctx, SnapshotRequest{RouteKey: routeKey(req), Symbol: req.Symbol})
		if err != nil {
			return Decision{}, err
		}
	}

	if g.symbolRulesReader != nil && domain.Market(req.Market) == domain.MarketPerpetualFutures {
		rules, err := g.symbolRulesReader.ReadSymbolRules(ctx, SnapshotRequest{RouteKey: routeKey(req), Symbol: req.Symbol})
		if err != nil {
			return Decision{}, err
		}
		snapshot.FuturesRiskMetadata = mergeRiskMetadata(snapshot.FuturesRiskMetadata, rules)
	}
	shouldLoadSpotFacts := domain.Market(req.Market) == domain.MarketSpot &&
		g.spotFactsReader != nil &&
		(req.SpotFacts == nil || !req.TrustedSpotFacts)
	if shouldLoadSpotFacts {
		facts, err := g.spotFactsReader.ReadSpotRiskFacts(ctx, req)
		if err != nil {
			return Decision{}, err
		}
		req.SpotFacts = &facts
	}
	if domain.Market(req.Market) == domain.MarketPerpetualFutures && needsSessionLeverage(snapshot, req.Symbol) && g.sessionConfigReader != nil && strings.TrimSpace(req.SessionID) != "" {
		config, err := g.sessionConfigReader.ReadSessionConfig(ctx, SessionConfigRequest{
			RouteKey:  routeKey(req),
			SessionID: strings.TrimSpace(req.SessionID),
			Symbol:    strings.ToUpper(strings.TrimSpace(req.Symbol)),
		})
		if err != nil {
			return Decision{}, err
		}
		snapshot.FuturesRiskMetadata = applySessionLeverage(snapshot.FuturesRiskMetadata, req.Symbol, config.Leverage)
	}

	switch domain.Market(req.Market) {
	case domain.MarketSpot:
		if req.SpotFacts == nil {
			return reject(
				reviewedAt,
				"SPOT_RISK_FACTS_UNAVAILABLE",
				"trusted Spot risk facts are required",
			), nil
		}
		if violation := validateSpotRisk(req, snapshot, *req.SpotFacts); violation.Code != "" {
			return rejectViolation(reviewedAt, violation), nil
		}
	case domain.MarketPerpetualFutures:
		if violation := validateFuturesBalance(req, snapshot); violation.Code != "" {
			return rejectViolation(reviewedAt, violation), nil
		}
	}

	return Decision{Status: DecisionAllow, ReviewedAt: reviewedAt}, nil
}

func (g *DefaultGate) reviewedAt() time.Time {
	if g == nil || g.now == nil {
		return time.Now().UTC()
	}
	return g.now().UTC()
}

type AllowGate struct{}

func (AllowGate) Review(_ context.Context, _ ReviewRequest) (Decision, error) {
	return Decision{Status: DecisionAllow, ReviewedAt: time.Now().UTC()}, nil
}

func routeKey(req ReviewRequest) RouteKey {
	return RouteKey{
		PortfolioID: req.PortfolioID,
		VenueID:     req.VenueID,
		UserID:      req.UserID,
		Environment: req.Environment,
		Exchange:    req.Exchange,
		Market:      req.Market,
	}
}

func pendingKey(req ReviewRequest) PendingRouteKey {
	return PendingRouteKey{
		PortfolioID:  req.PortfolioID,
		VenueID:      req.VenueID,
		Environment:  req.Environment,
		Exchange:     req.Exchange,
		Market:       req.Market,
		PositionSide: req.PositionSide,
		Symbol:       strings.ToUpper(strings.TrimSpace(req.Symbol)),
	}
}

func reject(reviewedAt time.Time, code, message string) Decision {
	return rejectViolation(reviewedAt, Violation{Code: code, Message: message})
}

func rejectViolation(reviewedAt time.Time, violation Violation) Decision {
	return Decision{
		Status:     DecisionReject,
		ReasonCode: violation.Code,
		Violations: []Violation{violation},
		ReviewedAt: reviewedAt,
	}
}

func priceBasis(req ReviewRequest) float64 {
	if req.PriceDecimal != nil {
		if price, ok := decimalFloat(*req.PriceDecimal); ok && price > 0 {
			return price
		}
	}
	markPrice, _ := decimalFloat(req.MarkPriceDecimal)
	return markPrice
}

func orderNotional(req ReviewRequest) float64 {
	price := priceBasis(req)
	if price <= 0 {
		return 0
	}
	qty, ok := decimalFloat(req.QtyDecimal)
	if !ok {
		return 0
	}
	return math.Abs(qty) * price
}

func decimalFloat(raw string) (float64, bool) {
	value, err := parseUnsignedDecimal(raw)
	if err != nil {
		return 0, false
	}
	display, _ := value.Float64()
	return display, true
}

func mergeRiskMetadata(primary, secondary []FuturesRiskMetadata) []FuturesRiskMetadata {
	if len(secondary) == 0 {
		return primary
	}
	bySymbol := map[string]FuturesRiskMetadata{}
	for _, item := range primary {
		bySymbol[strings.ToUpper(strings.TrimSpace(item.Symbol))] = item
	}
	for _, item := range secondary {
		key := strings.ToUpper(strings.TrimSpace(item.Symbol))
		merged := bySymbol[key]
		merged.Symbol = firstNonEmptyString(merged.Symbol, item.Symbol)
		if item.StepSize > 0 {
			merged.StepSize = item.StepSize
		}
		if item.TickSize > 0 {
			merged.TickSize = item.TickSize
		}
		if item.MinQty > 0 {
			merged.MinQty = item.MinQty
		}
		if item.MinNotional > 0 {
			merged.MinNotional = item.MinNotional
		}
		bySymbol[key] = merged
	}
	out := make([]FuturesRiskMetadata, 0, len(bySymbol))
	for _, item := range bySymbol {
		out = append(out, item)
	}
	return out
}

func needsSessionLeverage(snapshot Snapshot, symbol string) bool {
	metadata, ok := futuresMetadata(snapshot, symbol)
	return !ok || metadata.ConfiguredLeverage <= 0
}

func applySessionLeverage(items []FuturesRiskMetadata, symbol string, leverage float64) []FuturesRiskMetadata {
	if leverage <= 0 {
		return items
	}
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return items
	}
	out := make([]FuturesRiskMetadata, 0, len(items)+1)
	applied := false
	for _, item := range items {
		if strings.ToUpper(strings.TrimSpace(item.Symbol)) == symbol {
			if item.Symbol == "" {
				item.Symbol = symbol
			}
			if item.ConfiguredLeverage <= 0 {
				item.ConfiguredLeverage = leverage
			}
			applied = true
		}
		out = append(out, item)
	}
	if !applied {
		out = append(out, FuturesRiskMetadata{
			Symbol:             symbol,
			ConfiguredLeverage: leverage,
		})
	}
	return out
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
