package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func (s *PortfolioGRPCService) spotPreflightDecision(environment domain.Environment, action capability.SpotAction) capability.Decision {
	policy := s.spotPolicy
	if policy == nil {
		policy = capability.NewDisabledPolicy()
	}
	return policy.Check(environment, action, false)
}

func spotPreflightAction(req *portfoliov1.PreflightStrategySessionRequest) capability.SpotAction {
	if req.GetDebugPackage() {
		return capability.SpotActionDebug
	}
	return capability.SpotActionStart
}

func spotPreflightCapabilityMessage(action capability.SpotAction) string {
	if action == capability.SpotActionDebug {
		return "Offline Spot debug packages are disabled by product capability policy."
	}
	return "Spot session start is disabled by product capability policy."
}

func (s *PortfolioGRPCService) spotCapabilityVenueID(ctx context.Context, portfolioID int64, route adapter.ImplementationRoute) int64 {
	meta, err := s.repo.ResolveVenueRouteMeta(ctx, portfolioID, route.Exchange, route.Market)
	if err != nil || meta.Environment != route.Environment {
		return 0
	}
	return meta.VenueID
}

func spotPreflightIssues(requirement spotPreflightRouteRequirement, venueID int64, code, message string) []*portfoliov1.PreflightIssue {
	if len(requirement.Symbols) == 0 {
		return []*portfoliov1.PreflightIssue{newSpotPreflightIssue(requirement.Route, venueID, "", code, message)}
	}
	issues := make([]*portfoliov1.PreflightIssue, 0, len(requirement.Symbols))
	for _, symbol := range requirement.Symbols {
		issues = append(issues, newSpotPreflightIssue(requirement.Route, venueID, symbol.Symbol, code, message))
	}
	return issues
}

func adapterSpotPreflightIssues(requirement spotPreflightRouteRequirement, venueID int64, code, message string, retryable bool) []*portfoliov1.PreflightIssue {
	issues := spotPreflightIssues(requirement, venueID, code, message)
	for _, issue := range issues {
		issue.Source = "adapter"
		issue.Retryable = retryable
	}
	return issues
}

func newSpotPreflightIssue(route adapter.ImplementationRoute, venueID int64, symbol, code, message string) *portfoliov1.PreflightIssue {
	return &portfoliov1.PreflightIssue{
		Code:     code,
		Message:  message,
		Exchange: int32(route.Exchange),
		Market:   int32(route.Market),
		Symbol:   symbol,
		VenueId:  venueID,
		Source:   "preflight",
	}
}

func (s *PortfolioGRPCService) preflightSpotRoute(
	ctx context.Context,
	portfolio domain.Portfolio,
	requirement spotPreflightRouteRequirement,
	meta domain.VenueRouteMeta,
	sessionID string,
	factSink *[]orderrisk.StoredSpotRiskFact,
) []*portfoliov1.PreflightIssue {
	issues := make([]*portfoliov1.PreflightIssue, 0)
	symbols := make([]string, 0, len(requirement.Symbols))
	for _, required := range requirement.Symbols {
		if required.Symbol == "" {
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, "", "SPOT_SYMBOL_MISSING", "Spot symbol is required."))
			continue
		}
		symbols = append(symbols, required.Symbol)
	}

	account := &adapter.SpotAccountCapability{CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"}}
	credential := adapter.ParsedCredential{}
	if requirement.Route.Environment != domain.EnvironmentBacktest {
		if s.registry == nil {
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot account capability registry is unavailable.", true)...)
		}
		route := requirement.Route.Bind(meta.VenueID)
		validator, err := s.registry.CredentialValidator(route)
		if err != nil || validator == nil {
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_ACCOUNT_PERMISSION", "Spot credential validator is unavailable.", true)...)
		}
		reader, err := s.registry.PortfolioSnapshotReader(route)
		if err != nil || reader == nil {
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot account reader is unavailable.", true)...)
		}
		portfolioID := meta.PortfolioID
		if portfolioID == 0 {
			portfolioID = portfolio.PortfolioID
		}
		venue := domain.Venue{
			VenueID: meta.VenueID, UserID: meta.UserID, PortfolioID: &portfolioID,
			Exchange: meta.Exchange, Environment: meta.Environment, Market: meta.Market,
			Status: domain.VenueStatusActive, APIKey: meta.APIKey, CredentialInfo: meta.CredentialInfo,
			MarginMode: meta.MarginMode, PositionMode: meta.PositionMode,
		}
		credential, err = s.parsedCredentialForVenue(ctx, venue, validator)
		if err != nil {
			return append(issues, spotPreflightIssues(requirement, meta.VenueID, "SPOT_ACCOUNT_PERMISSION", "Spot credential is invalid or unavailable.")...)
		}
		accountSnapshot, err := reader.ReadPortfolioSnapshot(ctx, adapter.PortfolioSnapshotRequest{
			UserID: portfolio.UserID, PortfolioID: portfolio.PortfolioID, VenueID: meta.VenueID,
			Exchange: meta.Exchange, Environment: meta.Environment, Market: meta.Market, Credential: credential,
		})
		if err != nil {
			code, retryable := spotAccountPreflightClassification(err)
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, code, "Spot account capability could not be validated.", retryable)...)
		}
		if accountSnapshot.SpotAccount == nil {
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot account capability is missing.", false)...)
		}
		account = accountSnapshot.SpotAccount
	}
	if !account.CanTrade {
		return append(issues, spotPreflightIssues(requirement, meta.VenueID, "SPOT_TRADING_DISABLED", "Spot account trading is disabled.")...)
	}
	if len(symbols) == 0 {
		return issues
	}
	if s.registry == nil {
		return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot metadata registry is unavailable.", true)...)
	}
	route := requirement.Route.Bind(meta.VenueID)
	reader, err := s.registry.SpotSymbolRulesSnapshotReader(route)
	if err != nil || reader == nil {
		return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot metadata reader is unavailable.", true)...)
	}
	var riskReader adapter.SpotRiskFactsReader
	var riskReaderErr error
	if requirement.Route.Environment != domain.EnvironmentBacktest {
		riskReader, riskReaderErr = s.registry.SpotRiskFactsReader(route)
	}
	snapshot, err := reader.ReadSpotSymbolRulesSnapshot(ctx, adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: meta.VenueID, Exchange: meta.Exchange, Environment: meta.Environment, Market: meta.Market,
		Credential: credential, Symbols: append([]string(nil), symbols...),
	})
	missingSymbols := make(map[string]struct{})
	if err != nil {
		var metadataErr adapter.SpotMetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Code != adapter.CodeSpotSymbolMissing || len(metadataErr.Symbols) == 0 {
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot metadata snapshot is unavailable.", true)...)
		}
		for _, symbol := range metadataErr.Symbols {
			symbol = strings.ToUpper(strings.TrimSpace(symbol))
			if symbol == "" || !stringSliceContainsFold(symbols, symbol) {
				continue
			}
			missingSymbols[symbol] = struct{}{}
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, symbol, adapter.CodeSpotSymbolMissing, "Spot symbol metadata is missing."))
		}
		if len(missingSymbols) == 0 {
			return append(issues, adapterSpotPreflightIssues(requirement, meta.VenueID, "SPOT_METADATA_UNAVAILABLE", "Spot metadata snapshot is unavailable.", true)...)
		}
	}
	for _, required := range requirement.Symbols {
		if required.Symbol == "" {
			continue
		}
		if _, missing := missingSymbols[required.Symbol]; missing {
			continue
		}
		rule, ok := snapshot.RulesBySymbol[required.Symbol]
		if !ok || !strings.EqualFold(strings.TrimSpace(rule.Symbol), required.Symbol) {
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_SYMBOL_MISSING", "Spot symbol metadata is missing."))
			continue
		}
		issueStart := len(issues)
		if !strings.EqualFold(strings.TrimSpace(rule.QuoteAsset), "USDT") {
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_QUOTE_UNSUPPORTED", "Only USDT-quoted Spot symbols are supported."))
		}
		if !strings.EqualFold(strings.TrimSpace(rule.Status), "TRADING") {
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_SYMBOL_NOT_TRADING", "Spot symbol is not in TRADING status."))
		}
		if !rule.SpotTradingAllowed {
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_TRADING_DISABLED", "Spot trading is disabled for this symbol."))
		}
		if !spotAccountSatisfiesPermissionSets(account.Permissions, rule.PermissionSets) {
			issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_ACCOUNT_PERMISSION", "Spot account permissions do not satisfy the symbol permission sets."))
		}
		if required.OrderTarget {
			for _, orderType := range required.RequiredOrderTypes {
				if stringSliceContainsFold(rule.OrderTypes, orderType) {
					continue
				}
				issues = append(issues, newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_ORDER_TYPE_UNSUPPORTED", fmt.Sprintf("Spot order type %s is unsupported for this symbol.", orderType)))
			}
		}
		factRule := rule
		factFilters := snapshot.AccountFilters
		factCapturedAt := snapshot.ReadAt.UTC()
		factReferencePrice := ""
		factAveragePrice := ""
		var factAveragePriceMins int32
		var factOpenOrders []orderrisk.SpotOpenOrder
		if len(issues) == issueStart && required.OrderTarget && requirement.Route.Environment != domain.EnvironmentBacktest {
			if riskReaderErr != nil || riskReader == nil {
				issue := newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_RISK_FACTS_UNAVAILABLE", "Spot risk facts reader is unavailable.")
				issue.Source = "adapter"
				issue.Retryable = true
				issues = append(issues, issue)
			} else {
				fresh, freshErr := riskReader.ReadSpotRiskFacts(ctx, adapter.SpotRiskFactsRequest{
					VenueID: meta.VenueID, Exchange: meta.Exchange, Environment: meta.Environment,
					Market: meta.Market, Symbol: required.Symbol, Credential: credential,
				})
				if freshErr != nil || !validSpotRiskSnapshot(required, account, fresh) {
					issue := newSpotPreflightIssue(requirement.Route, meta.VenueID, required.Symbol, "SPOT_RISK_FACTS_UNAVAILABLE", "Authoritative Spot risk facts are unavailable.")
					issue.Source = "adapter"
					issue.Retryable = true
					issues = append(issues, issue)
				} else {
					factRule = fresh.Rule
					factFilters = fresh.AccountFilters
					factCapturedAt = fresh.ReadAt.UTC()
					factReferencePrice = strings.TrimSpace(fresh.ReferencePriceDecimal)
					factAveragePrice = strings.TrimSpace(fresh.AveragePriceDecimal)
					factAveragePriceMins = fresh.AveragePriceMins
					factOpenOrders = make([]orderrisk.SpotOpenOrder, 0, len(fresh.OpenOrders))
					for _, order := range fresh.OpenOrders {
						factOpenOrders = append(factOpenOrders, orderrisk.SpotOpenOrder{
							Symbol: order.Symbol, Side: order.Side,
							OrigQtyDecimal: order.OrigQtyDecimal, ExecutedQtyDecimal: order.ExecutedQtyDecimal,
						})
					}
				}
			}
		}
		if len(issues) == issueStart && factSink != nil && required.OrderTarget {
			capturedAt := factCapturedAt
			if capturedAt.IsZero() {
				capturedAt = time.Now().UTC()
			}
			snapshotID := spotRiskSnapshotID(sessionID, meta, required.Symbol)
			facts := orderrisk.SpotRiskFacts{
				SnapshotID: snapshotID, CapturedAt: capturedAt, OrderTarget: required.OrderTarget, Metadata: factRule,
				ExchangeFilters:       append([]adapter.SymbolFilter(nil), factFilters.ExchangeFilters...),
				SymbolFilters:         append([]adapter.SymbolFilter(nil), factFilters.SymbolFilters...),
				AssetFilters:          append([]adapter.AssetFilter(nil), factFilters.AssetFilters...),
				ReferencePriceDecimal: factReferencePrice, AveragePriceDecimal: factAveragePrice,
				AveragePriceMins: factAveragePriceMins, OpenOrders: factOpenOrders,
			}
			*factSink = append(*factSink, orderrisk.StoredSpotRiskFact{
				SnapshotID: snapshotID, SessionID: strings.TrimSpace(sessionID),
				PortfolioID: portfolio.PortfolioID, VenueID: meta.VenueID, UserID: portfolio.UserID,
				Exchange: int32(meta.Exchange), Environment: int32(meta.Environment), Market: int32(meta.Market),
				Symbol: required.Symbol, CapturedAt: capturedAt, Facts: facts,
			})
		}
	}
	return issues
}

func validSpotRiskSnapshot(required spotPreflightSymbolRequirement, account *adapter.SpotAccountCapability, snapshot adapter.SpotRiskFactsSnapshot) bool {
	rule := snapshot.Rule
	if !strings.EqualFold(strings.TrimSpace(rule.Symbol), required.Symbol) ||
		!strings.EqualFold(strings.TrimSpace(rule.QuoteAsset), "USDT") ||
		!strings.EqualFold(strings.TrimSpace(rule.Status), "TRADING") ||
		!rule.SpotTradingAllowed || strings.TrimSpace(rule.BaseAsset) == "" ||
		!spotAccountSatisfiesPermissionSets(account.Permissions, rule.PermissionSets) ||
		strings.TrimSpace(snapshot.ReferencePriceDecimal) == "" {
		return false
	}
	for _, orderType := range required.RequiredOrderTypes {
		if !stringSliceContainsFold(rule.OrderTypes, orderType) {
			return false
		}
	}
	return true
}

func spotRiskSnapshotID(sessionID string, meta domain.VenueRouteMeta, symbol string) string {
	identity := fmt.Sprintf("%s:%d:%d:%d:%s", strings.TrimSpace(sessionID), meta.VenueID, meta.Exchange, meta.Market, strings.ToUpper(strings.TrimSpace(symbol)))
	if strings.TrimSpace(sessionID) == "" {
		identity = uuid.NewString() + ":" + identity
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(identity)).String()
}

func spotAccountPreflightClassification(err error) (string, bool) {
	var typed adapter.Error
	if errors.As(err, &typed) {
		switch typed.Code {
		case adapter.CodeSpotAccountTradingDisabled:
			return "SPOT_TRADING_DISABLED", false
		case adapter.CodeSpotAccountPermission, adapter.CodeSpotAccountSignature:
			return "SPOT_ACCOUNT_PERMISSION", false
		}
		return "SPOT_METADATA_UNAVAILABLE", typed.Retryable
	}
	return "SPOT_METADATA_UNAVAILABLE", true
}

func spotAccountSatisfiesPermissionSets(accountPermissions []string, permissionSets [][]string) bool {
	if len(permissionSets) == 0 {
		return false
	}
	for _, alternatives := range permissionSets {
		if len(alternatives) == 0 {
			return false
		}
		matched := false
		for _, alternative := range alternatives {
			if stringSliceContainsFold(accountPermissions, alternative) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func stringSliceContainsFold(values []string, want string) bool {
	want = strings.TrimSpace(want)
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), want) {
			return true
		}
	}
	return false
}

type spotPreflightSymbolRequirement struct {
	Symbol             string
	OrderTarget        bool
	RequiredOrderTypes []string
}

type spotPreflightRouteRequirement struct {
	Route   adapter.ImplementationRoute
	Symbols []spotPreflightSymbolRequirement
}

func collectSpotPreflightRequirements(req *portfoliov1.PreflightStrategySessionRequest, environment domain.Environment) ([]spotPreflightRouteRequirement, error) {
	ordered := make([]spotPreflightRouteRequirement, 0)
	indexes := make(map[adapter.ImplementationRoute]int)
	ensureRoute := func(exchangeValue domain.Exchange, market domain.Market) int {
		route := adapter.ImplementationRoute{Exchange: exchangeValue, Environment: environment, Market: market}
		if index, ok := indexes[route]; ok {
			return index
		}
		indexes[route] = len(ordered)
		ordered = append(ordered, spotPreflightRouteRequirement{Route: route})
		return len(ordered) - 1
	}
	for _, required := range req.GetRequiredRoutes() {
		exchangeValue, err := validateExchange(required.GetExchange())
		if err != nil {
			return nil, err
		}
		market, err := validateMarket(required.GetMarket())
		if err != nil {
			return nil, err
		}
		if market == domain.MarketSpot {
			ensureRoute(exchangeValue, market)
		}
	}
	for _, required := range req.GetRequiredSymbols() {
		exchangeValue, err := validateExchange(required.GetExchange())
		if err != nil {
			return nil, err
		}
		market, err := validateMarket(required.GetMarket())
		if err != nil {
			return nil, err
		}
		if market != domain.MarketSpot {
			continue
		}
		index := ensureRoute(exchangeValue, market)
		symbol := strings.ToUpper(strings.TrimSpace(required.GetSymbol()))
		orderTypes := normalizePreflightOrderTypes(required.GetRequiredOrderTypes())
		merged := false
		if symbol != "" {
			for existingIndex := range ordered[index].Symbols {
				existing := &ordered[index].Symbols[existingIndex]
				if existing.Symbol != symbol {
					continue
				}
				existing.OrderTarget = existing.OrderTarget || required.GetOrderTarget()
				if required.GetOrderTarget() {
					existing.RequiredOrderTypes = mergePreflightOrderTypes(existing.RequiredOrderTypes, orderTypes)
				}
				merged = true
				break
			}
		}
		if merged {
			continue
		}
		if !required.GetOrderTarget() {
			orderTypes = nil
		}
		ordered[index].Symbols = append(ordered[index].Symbols, spotPreflightSymbolRequirement{
			Symbol: symbol, OrderTarget: required.GetOrderTarget(), RequiredOrderTypes: orderTypes,
		})
	}
	return ordered, nil
}

func normalizePreflightOrderTypes(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.ToUpper(strings.TrimSpace(value))
		if value == "" || stringSliceContainsFold(out, value) {
			continue
		}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func mergePreflightOrderTypes(left, right []string) []string {
	return normalizePreflightOrderTypes(append(append([]string(nil), left...), right...))
}
