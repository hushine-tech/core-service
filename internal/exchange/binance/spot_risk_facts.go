package binance

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type spotRiskFactsReader struct {
	route          adapter.Route
	baseURL        string
	httpClient     *http.Client
	metadataReader adapter.SpotSymbolRulesSnapshotReader
	now            func() time.Time
}

func (r spotRiskFactsReader) ReadSpotRiskFacts(ctx context.Context, req adapter.SpotRiskFactsRequest) (adapter.SpotRiskFactsSnapshot, error) {
	if r.route.Market != domain.MarketSpot || r.route.Environment == domain.EnvironmentBacktest {
		return adapter.SpotRiskFactsSnapshot{}, adapter.CapabilityUnsupported("spot_risk_facts_reader")
	}
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" || r.metadataReader == nil {
		return adapter.SpotRiskFactsSnapshot{}, fmt.Errorf("Spot risk facts reader is not configured")
	}
	metadata, err := r.metadataReader.ReadSpotSymbolRulesSnapshot(ctx, adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
		Credential: req.Credential, Symbols: []string{symbol},
	})
	if err != nil {
		return adapter.SpotRiskFactsSnapshot{}, err
	}
	rule, ok := metadata.RulesBySymbol[symbol]
	if !ok || !strings.EqualFold(rule.Symbol, symbol) {
		return adapter.SpotRiskFactsSnapshot{}, fmt.Errorf("Spot risk metadata missing symbol %s", symbol)
	}
	filters, openOrders, err := readSpotAccountRiskFacts(ctx, r.baseURL, r.httpClient, symbol, req.Credential)
	if err != nil {
		return adapter.SpotRiskFactsSnapshot{}, err
	}
	avgPriceMins, err := requiredSpotAveragePriceMins(rule.Filters)
	if err != nil {
		return adapter.SpotRiskFactsSnapshot{}, err
	}
	reference, err := readSpotReferencePrice(ctx, r.baseURL, r.httpClient, symbol, avgPriceMins)
	if err != nil {
		return adapter.SpotRiskFactsSnapshot{}, err
	}
	readAt := time.Now().UTC()
	if r.now != nil {
		readAt = r.now().UTC()
	}
	return adapter.SpotRiskFactsSnapshot{
		Rule:                  rule,
		AccountFilters:        filters,
		ReferencePriceDecimal: reference.ReferencePriceDecimal,
		AveragePriceDecimal:   reference.AveragePriceDecimal,
		AveragePriceMins:      reference.AveragePriceMins,
		OpenOrders:            openOrders,
		ReadAt:                readAt,
	}, nil
}

func requiredSpotAveragePriceMins(filters []adapter.SymbolFilter) (int32, error) {
	var required int32
	for _, filter := range filters {
		switch normalizedBinanceFilterType(filter.FilterType) {
		case "PERCENT_PRICE", "PERCENT_PRICE_BY_SIDE", "MIN_NOTIONAL", "NOTIONAL":
		default:
			continue
		}
		if filter.AvgPriceMins == 0 {
			continue
		}
		if required != 0 && required != filter.AvgPriceMins {
			return 0, fmt.Errorf("inconsistent Spot avgPriceMins values: %d and %d", required, filter.AvgPriceMins)
		}
		required = filter.AvgPriceMins
	}
	return required, nil
}

func normalizedBinanceFilterType(filterType string) string {
	return strings.ToUpper(strings.TrimSpace(filterType))
}
