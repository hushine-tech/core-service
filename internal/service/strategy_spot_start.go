package service

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/core-service/internal/repository"
)

const strategySpotRiskFactsInvalid = "SPOT_RISK_FACTS_INVALID"

type strategySpotTarget struct {
	meta          domain.VenueRouteMeta
	requiredTypes []string
}

func (s *PortfolioGRPCService) validateStrategySpotRiskFacts(
	ctx context.Context,
	portfolio domain.Portfolio,
	sessionID string,
	requiredSymbols []*portfoliov1.RequiredSymbol,
	snapshots []*portfoliov1.SpotRiskFactSnapshot,
) ([]orderrisk.StoredSpotRiskFact, *portfoliov1.PreflightIssue, error) {
	targets := make(map[string]strategySpotTarget)
	for _, required := range requiredSymbols {
		if required == nil || domain.Market(required.GetMarket()) != domain.MarketSpot || !required.GetOrderTarget() {
			continue
		}
		exchange, err := validateExchange(required.GetExchange())
		if err != nil {
			return nil, nil, err
		}
		symbol := strings.ToUpper(strings.TrimSpace(required.GetSymbol()))
		key := strategySpotTargetKey(exchange, symbol)
		if symbol == "" || key == "" {
			return nil, strategyIssue(strategySpotRiskFactsInvalid, "Spot risk target is invalid", environmentFromPortfolio(portfolio), exchange, domain.MarketSpot, symbol, false), nil
		}
		if _, duplicate := targets[key]; duplicate {
			return nil, strategyIssue(strategySpotRiskFactsInvalid, "Spot risk target is duplicated", environmentFromPortfolio(portfolio), exchange, domain.MarketSpot, symbol, false), nil
		}
		meta, err := s.repo.ResolveVenueRouteMeta(ctx, portfolio.PortfolioID, exchange, domain.MarketSpot)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return nil, strategyIssue("VENUE_MISSING", "active Spot venue is missing", environmentFromPortfolio(portfolio), exchange, domain.MarketSpot, symbol, false), nil
			}
			return nil, nil, err
		}
		targets[key] = strategySpotTarget{meta: meta, requiredTypes: append([]string(nil), required.GetRequiredOrderTypes()...)}
	}

	byKey := make(map[string]*portfoliov1.SpotRiskFactSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		if snapshot == nil {
			return nil, strategyIssue(strategySpotRiskFactsInvalid, "Spot risk snapshot is missing", environmentFromPortfolio(portfolio), 0, domain.MarketSpot, "", false), nil
		}
		key := strategySpotTargetKey(domain.Exchange(snapshot.GetExchange()), snapshot.GetSymbol())
		if _, duplicate := byKey[key]; key == "" || duplicate {
			return nil, strategyIssue(strategySpotRiskFactsInvalid, "Spot risk snapshot set does not match declared targets", environmentFromPortfolio(portfolio), domain.Exchange(snapshot.GetExchange()), domain.MarketSpot, snapshot.GetSymbol(), false), nil
		}
		byKey[key] = snapshot
	}
	if len(byKey) != len(targets) {
		return nil, strategyIssue(strategySpotRiskFactsInvalid, "Spot risk snapshot set does not match declared targets", environmentFromPortfolio(portfolio), 0, domain.MarketSpot, "", false), nil
	}

	keys := make([]string, 0, len(targets))
	for key := range targets {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	facts := make([]orderrisk.StoredSpotRiskFact, 0, len(keys))
	for _, key := range keys {
		target := targets[key]
		snapshot := byKey[key]
		if snapshot == nil {
			return nil, strategyIssue(strategySpotRiskFactsInvalid, "Spot risk snapshot set does not match declared targets", environmentFromPortfolio(portfolio), target.meta.Exchange, domain.MarketSpot, "", false), nil
		}
		record, err := strategySpotRiskRecord(portfolio, sessionID, target, snapshot)
		if err != nil {
			return nil, strategyIssue(strategySpotRiskFactsInvalid, err.Error(), environmentFromPortfolio(portfolio), target.meta.Exchange, domain.MarketSpot, snapshot.GetSymbol(), false), nil
		}
		facts = append(facts, record)
	}
	return facts, nil, nil
}

func strategySpotTargetKey(exchange domain.Exchange, symbol string) string {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if exchange == 0 || symbol == "" {
		return ""
	}
	return fmt.Sprintf("%d:%s", exchange, symbol)
}

func strategySpotRiskRecord(
	portfolio domain.Portfolio,
	sessionID string,
	target strategySpotTarget,
	snapshot *portfoliov1.SpotRiskFactSnapshot,
) (orderrisk.StoredSpotRiskFact, error) {
	symbol := strings.ToUpper(strings.TrimSpace(snapshot.GetSymbol()))
	environment := environmentFromPortfolio(portfolio)
	if snapshot.GetVenueId() != target.meta.VenueID ||
		domain.Exchange(snapshot.GetExchange()) != target.meta.Exchange ||
		domain.Environment(snapshot.GetEnvironment()) != environment ||
		domain.Market(snapshot.GetMarket()) != domain.MarketSpot ||
		target.meta.Environment != environment {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("Spot risk snapshot route does not match the Session target")
	}
	expectedID := spotRiskSnapshotID(sessionID, target.meta, symbol)
	if strings.TrimSpace(snapshot.GetSnapshotId()) != expectedID {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("Spot risk snapshot identity does not match the Session target")
	}
	if snapshot.GetCapturedAt() == nil || snapshot.GetCapturedAt().CheckValid() != nil {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("Spot risk snapshot capture time is invalid")
	}
	metadata := snapshot.GetMetadata()
	if metadata == nil || !strings.EqualFold(strings.TrimSpace(metadata.GetSymbol()), symbol) ||
		!strings.EqualFold(strings.TrimSpace(metadata.GetQuoteAsset()), "USDT") ||
		!strings.EqualFold(strings.TrimSpace(metadata.GetStatus()), "TRADING") ||
		!metadata.GetSpotTradingAllowed() || strings.TrimSpace(metadata.GetBaseAsset()) == "" {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("Spot risk snapshot metadata is invalid")
	}
	for _, requiredType := range target.requiredTypes {
		if !stringSliceContainsFold(metadata.GetOrderTypes(), requiredType) {
			return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("Spot risk snapshot does not support required order type")
		}
	}
	capturedAt := snapshot.GetCapturedAt().AsTime().UTC()
	rule := adapter.SpotSymbolRule{
		Symbol: symbol, Status: strings.ToUpper(strings.TrimSpace(metadata.GetStatus())),
		BaseAsset:          strings.ToUpper(strings.TrimSpace(metadata.GetBaseAsset())),
		QuoteAsset:         strings.ToUpper(strings.TrimSpace(metadata.GetQuoteAsset())),
		BaseAssetPrecision: metadata.GetBaseAssetPrecision(), QuoteAssetPrecision: metadata.GetQuoteAssetPrecision(),
		SpotTradingAllowed: metadata.GetSpotTradingAllowed(),
		PermissionSets:     make([][]string, 0, len(metadata.GetPermissionSets())),
		OrderTypes:         append([]string(nil), metadata.GetOrderTypes()...),
		Filters:            make([]adapter.SymbolFilter, 0, len(metadata.GetFilters())),
	}
	for _, group := range metadata.GetPermissionSets() {
		rule.PermissionSets = append(rule.PermissionSets, append([]string(nil), group.GetAlternatives()...))
	}
	for _, filter := range metadata.GetFilters() {
		rule.Filters = append(rule.Filters, strategySpotSymbolFilter(filter))
	}
	facts := orderrisk.SpotRiskFacts{
		SnapshotID: snapshot.GetSnapshotId(), CapturedAt: capturedAt, OrderTarget: true,
		Metadata: rule, ReferencePriceDecimal: snapshot.GetReferencePriceDecimal(),
		AveragePriceDecimal: snapshot.GetAveragePriceDecimal(), AveragePriceMins: snapshot.GetAveragePriceMins(),
	}
	for _, filter := range snapshot.GetExchangeFilters() {
		facts.ExchangeFilters = append(facts.ExchangeFilters, strategySpotSymbolFilter(filter))
	}
	for _, filter := range snapshot.GetSymbolFilters() {
		facts.SymbolFilters = append(facts.SymbolFilters, strategySpotSymbolFilter(filter))
	}
	for _, filter := range snapshot.GetAssetFilters() {
		facts.AssetFilters = append(facts.AssetFilters, adapter.AssetFilter{
			FilterType: filter.GetFilterType(), Asset: filter.GetAsset(), Limit: filter.GetLimit(),
		})
	}
	for _, order := range snapshot.GetOpenOrders() {
		origQty, origOK := new(big.Rat).SetString(strings.TrimSpace(order.GetOrigQtyDecimal()))
		executedQty, executedOK := new(big.Rat).SetString(strings.TrimSpace(order.GetExecutedQtyDecimal()))
		side := strings.ToUpper(strings.TrimSpace(order.GetSide()))
		if strings.TrimSpace(order.GetSymbol()) == "" || (side != "BUY" && side != "SELL") ||
			!origOK || !executedOK || origQty.Sign() <= 0 || executedQty.Sign() < 0 || executedQty.Cmp(origQty) > 0 {
			return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("Spot risk snapshot open order is invalid")
		}
		facts.OpenOrders = append(facts.OpenOrders, orderrisk.SpotOpenOrder{
			Symbol: strings.ToUpper(strings.TrimSpace(order.GetSymbol())), Side: side,
			OrigQtyDecimal: strings.TrimSpace(order.GetOrigQtyDecimal()), ExecutedQtyDecimal: strings.TrimSpace(order.GetExecutedQtyDecimal()),
		})
	}
	return orderrisk.StoredSpotRiskFact{
		SnapshotID: snapshot.GetSnapshotId(), SessionID: strings.TrimSpace(sessionID),
		PortfolioID: portfolio.PortfolioID, VenueID: target.meta.VenueID, UserID: portfolio.UserID,
		Exchange: int32(target.meta.Exchange), Environment: int32(environment), Market: int32(domain.MarketSpot),
		Symbol: symbol, CapturedAt: capturedAt, Facts: facts,
	}, nil
}

func strategySpotSymbolFilter(raw *portfoliov1.SpotSymbolFilter) adapter.SymbolFilter {
	if raw == nil {
		return adapter.SymbolFilter{}
	}
	return adapter.SymbolFilter{
		FilterType: raw.GetFilterType(), MinPrice: raw.GetMinPrice(), MaxPrice: raw.GetMaxPrice(), TickSize: raw.GetTickSize(),
		MinQty: raw.GetMinQty(), MaxQty: raw.GetMaxQty(), StepSize: raw.GetStepSize(),
		MinNotional: raw.GetMinNotional(), MaxNotional: raw.GetMaxNotional(),
		MultiplierUp: raw.GetMultiplierUp(), MultiplierDown: raw.GetMultiplierDown(),
		BidMultiplierUp: raw.GetBidMultiplierUp(), BidMultiplierDown: raw.GetBidMultiplierDown(),
		AskMultiplierUp: raw.GetAskMultiplierUp(), AskMultiplierDown: raw.GetAskMultiplierDown(),
		ApplyToMarket: raw.GetApplyToMarket(), ApplyMinToMarket: raw.GetApplyMinToMarket(), ApplyMaxToMarket: raw.GetApplyMaxToMarket(),
		AvgPriceMins: raw.GetAvgPriceMins(), Limit: raw.GetLimit(), RawJSON: raw.GetRawJson(),
		MaxPosition: raw.GetMaxPosition(), MaxNumOrders: raw.GetMaxNumOrders(), MaxNumAlgoOrders: raw.GetMaxNumAlgoOrders(),
		MaxNumIcebergOrders: raw.GetMaxNumIcebergOrders(), MaxNumOrderAmends: raw.GetMaxNumOrderAmends(),
		MaxNumOrderLists: raw.GetMaxNumOrderLists(),
	}
}
