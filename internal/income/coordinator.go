package income

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const fundingFeeIncomeType = "FUNDING_FEE"

type ReconciliationRoute struct {
	Route      adapter.Route
	Credential adapter.ParsedCredential
}

type BacktestFundingRequest struct {
	UserID       int64
	SessionID    string
	Route        adapter.Route
	Fact         adapter.FundingFact
	PositionMode string
	PositionLegs []adapter.FundingPositionLeg
}

type CoordinatorConfig struct {
	Trigger func(adapter.Route, string, string)
}

type Coordinator struct {
	registry  *adapter.Registry
	repo      Repository
	projector *PositionProjector
	trigger   func(adapter.Route, string, string)
}

func NewCoordinator(registry *adapter.Registry, repo Repository, projector *PositionProjector, cfg CoordinatorConfig) *Coordinator {
	return &Coordinator{registry: registry, repo: repo, projector: projector, trigger: cfg.Trigger}
}

func (c *Coordinator) HandleAccountEvent(ctx context.Context, route ReconciliationRoute, event adapter.UserDataEvent) error {
	if c == nil || c.projector == nil || c.repo == nil || c.registry == nil {
		return fmt.Errorf("Funding Coordinator is not configured")
	}
	if event.Kind != adapter.UserDataEventAccountUpdate || event.Account == nil {
		return fmt.Errorf("Funding Coordinator requires a canonical Account event")
	}
	at := event.TransactionTime
	if at.IsZero() {
		at = event.EventTime
	}
	owner, err := c.owner(ctx, route.Route, at)
	if err != nil {
		return err
	}
	if err := c.projector.ApplyAccountEvent(ctx, owner.SessionID, owner.VenueID, event); err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(event.Account.Reason), "funding_fee") {
		return nil
	}
	symbols, err := c.projector.SymbolsAt(ctx, owner.SessionID, owner.VenueID, at)
	if err != nil {
		return err
	}
	for _, symbol := range symbols {
		confirmation, err := c.settleExchangeWithMetadata(ctx, route, owner, adapter.IncomeRecord{
			IncomeType: fundingFeeIncomeType, Symbol: symbol, Asset: "USDT", OccurredAt: at,
			RawPayload: json.RawMessage(`{}`),
		}, EntryPendingActual)
		if err != nil {
			return err
		}
		if c.trigger != nil {
			c.trigger(route.Route, owner.SessionID, confirmation.Entry.SettlementKey)
		}
	}
	return nil
}

func (c *Coordinator) ConfirmIncome(ctx context.Context, route ReconciliationRoute, record adapter.IncomeRecord) (Entry, ApplyOutcome, error) {
	confirmation, err := c.ConfirmIncomeForReconciliation(ctx, route, record)
	return confirmation.Entry, confirmation.Outcome, err
}

func (c *Coordinator) ConfirmIncomeForReconciliation(ctx context.Context, route ReconciliationRoute, record adapter.IncomeRecord) (IncomeConfirmation, error) {
	if c == nil || c.projector == nil || c.repo == nil || c.registry == nil {
		return IncomeConfirmation{}, fmt.Errorf("Funding Coordinator is not configured")
	}
	if !strings.EqualFold(strings.TrimSpace(record.IncomeType), fundingFeeIncomeType) ||
		strings.TrimSpace(record.ExternalTransactionID) == "" || strings.TrimSpace(record.SignedAmountDecimal) == "" ||
		strings.TrimSpace(record.Symbol) == "" || strings.TrimSpace(record.Asset) == "" || record.OccurredAt.IsZero() {
		return IncomeConfirmation{}, fmt.Errorf("invalid confirmed Funding Income record")
	}
	owner, err := c.owner(ctx, route.Route, record.OccurredAt)
	if err != nil {
		return IncomeConfirmation{}, err
	}
	return c.settleExchangeWithMetadata(ctx, route, owner, record, EntryConfirmed)
}

func (c *Coordinator) SettleBacktestFunding(ctx context.Context, request BacktestFundingRequest) (Entry, ApplyOutcome, error) {
	if c == nil || c.repo == nil || c.registry == nil {
		return Entry{}, ApplyOutcome{}, fmt.Errorf("Funding Coordinator is not configured")
	}
	fact := request.Fact
	if request.Route.Environment != domain.EnvironmentBacktest || request.Route.Market != domain.MarketPerpetualFutures ||
		request.UserID <= 0 || strings.TrimSpace(request.SessionID) == "" || strings.TrimSpace(request.PositionMode) == "" || len(request.PositionLegs) == 0 ||
		strings.TrimSpace(fact.Symbol) == "" || fact.FundingTime.IsZero() || strings.TrimSpace(fact.FundingRateDecimal) == "" ||
		strings.TrimSpace(fact.MarkPriceDecimal) == "" || strings.TrimSpace(fact.SettlementAsset) == "" {
		return Entry{}, ApplyOutcome{}, fmt.Errorf("invalid Backtest Funding settlement request")
	}
	owner, err := c.repo.FindBacktestSessionVenue(
		ctx, request.UserID, strings.TrimSpace(request.SessionID), request.Route, fact.FundingTime,
	)
	if err != nil {
		return Entry{}, ApplyOutcome{}, err
	}
	if owner.SessionID != strings.TrimSpace(request.SessionID) {
		return Entry{}, ApplyOutcome{}, fmt.Errorf("%w: Backtest Funding Session does not match occurrence owner", ErrIntegrity)
	}
	fact, positionMode, positionLegs, err := bindBacktestFundingFacts(owner, fact, request.PositionMode, request.PositionLegs)
	if err != nil {
		return Entry{}, ApplyOutcome{}, err
	}
	calculator, err := c.registry.FundingSettlementCalculator(request.Route)
	if err != nil {
		return Entry{}, ApplyOutcome{}, err
	}
	result, err := calculator.CalculateFundingSettlement(ctx, adapter.FundingSettlementRequest{
		Route: request.Route, FundingTime: fact.FundingTime,
		FundingRateDecimal: fact.FundingRateDecimal, MarkPriceDecimal: fact.MarkPriceDecimal,
		SettlementAsset: fact.SettlementAsset, PositionMode: positionMode, PositionLegs: positionLegs,
	})
	if err != nil {
		return Entry{}, ApplyOutcome{}, err
	}
	result = canonicalFundingSettlementIdentifiers(result)
	details, err := fundingCalculationDetails(fact, result)
	if err != nil {
		return Entry{}, ApplyOutcome{}, err
	}
	apply := ApplyRequest{UserID: request.UserID, Route: request.Route, Entry: Entry{
		SessionID: owner.SessionID, VenueID: owner.VenueID, IncomeType: fundingFeeIncomeType,
		Source: SourceBacktest, SettlementKey: fundingSettlementKey(request.Route, owner.SessionID, fact),
		Symbol: fact.Symbol, Asset: fact.SettlementAsset, OccurredAt: fact.FundingTime,
		CalculatedAmountDecimal: result.CalculatedAmountDecimal, AppliedAmountDecimal: result.AppliedAmountDecimal,
		ReconciliationDeltaDecimal: result.ReconciliationDeltaDecimal, CalculationDetails: details,
		RawPayload: json.RawMessage(`{}`), Status: EntryCalculated,
	}}
	apply.WalletLegs = make([]WalletApplicationLeg, 0, len(result.Legs))
	for _, leg := range result.Legs {
		apply.WalletLegs = append(apply.WalletLegs, WalletApplicationLeg{
			Symbol: leg.Symbol, PositionSide: leg.PositionSide, MarginMode: leg.MarginMode, AmountDecimal: leg.AppliedAmountDecimal,
		})
	}
	return c.repo.UpsertAndApply(ctx, apply)
}

func (c *Coordinator) settleExchangeWithMetadata(ctx context.Context, route ReconciliationRoute, owner SessionVenue, record adapter.IncomeRecord, status EntryStatus) (IncomeConfirmation, error) {
	factReader, err := c.registry.FundingFactReader(route.Route)
	if err != nil {
		return IncomeConfirmation{}, err
	}
	fact, err := factReader.ReadFundingFact(ctx, adapter.FundingFactRequest{
		Route: route.Route, Symbol: record.Symbol, FundingTime: record.OccurredAt,
	})
	if err != nil {
		return IncomeConfirmation{}, err
	}
	if !fact.FundingTime.Equal(record.OccurredAt) || !strings.EqualFold(fact.Symbol, record.Symbol) ||
		!strings.EqualFold(fact.SettlementAsset, record.Asset) {
		return IncomeConfirmation{}, fmt.Errorf("Funding fact does not match Income occurrence")
	}
	legs, err := c.projector.LegsAt(ctx, owner.SessionID, owner.VenueID, fact.Symbol, fact.FundingTime)
	if err != nil {
		return IncomeConfirmation{}, err
	}
	calculator, err := c.registry.FundingSettlementCalculator(route.Route)
	if err != nil {
		return IncomeConfirmation{}, err
	}
	var actual *string
	if status == EntryConfirmed {
		value := record.SignedAmountDecimal
		actual = &value
	}
	result, err := calculator.CalculateFundingSettlement(ctx, adapter.FundingSettlementRequest{
		Route: route.Route, FundingTime: fact.FundingTime,
		FundingRateDecimal: fact.FundingRateDecimal, MarkPriceDecimal: fact.MarkPriceDecimal,
		SettlementAsset: fact.SettlementAsset, PositionMode: incomePositionMode(owner.PositionMode),
		PositionLegs: legs, ActualAmountDecimal: actual,
	})
	if err != nil {
		return IncomeConfirmation{}, err
	}
	details, err := fundingCalculationDetails(fact, result)
	if err != nil {
		return IncomeConfirmation{}, err
	}
	exchangeAmount := actual
	raw := record.RawPayload
	if len(raw) == 0 || !json.Valid(raw) {
		raw = json.RawMessage(`{}`)
	}
	entry := Entry{
		SessionID: owner.SessionID, VenueID: owner.VenueID, IncomeType: fundingFeeIncomeType,
		Source: SourceExchange, ExternalTransactionID: record.ExternalTransactionID,
		SettlementKey: fundingSettlementKey(route.Route, owner.SessionID, fact),
		Symbol:        fact.Symbol, Asset: fact.SettlementAsset, OccurredAt: fact.FundingTime,
		CalculatedAmountDecimal: result.CalculatedAmountDecimal, ExchangeAmountDecimal: exchangeAmount,
		AppliedAmountDecimal: result.AppliedAmountDecimal, ReconciliationDeltaDecimal: result.ReconciliationDeltaDecimal,
		CalculationDetails: details, RawPayload: raw, Status: status,
	}
	request := ApplyRequest{Entry: entry}
	if status == EntryConfirmed {
		request.WalletLegs = make([]WalletApplicationLeg, 0, len(result.Legs))
		for _, leg := range result.Legs {
			request.WalletLegs = append(request.WalletLegs, WalletApplicationLeg{
				Symbol: leg.Symbol, PositionSide: leg.PositionSide, MarginMode: leg.MarginMode, AmountDecimal: leg.AppliedAmountDecimal,
			})
		}
	}
	entry, outcome, err := c.repo.UpsertAndApply(ctx, request)
	if err != nil {
		return IncomeConfirmation{}, err
	}
	var nextFunding *time.Time
	if fact.NextFundingTime != nil {
		next := fact.NextFundingTime.UTC()
		nextFunding = &next
	}
	return IncomeConfirmation{Entry: entry, Outcome: outcome, NextFundingTime: nextFunding}, nil
}

func (c *Coordinator) owner(ctx context.Context, route adapter.Route, at time.Time) (SessionVenue, error) {
	if route.Market != domain.MarketPerpetualFutures {
		return SessionVenue{}, adapter.CapabilityUnsupported("funding_income")
	}
	owner, err := c.repo.FindSessionVenueAt(ctx, route.VenueID, at)
	if err != nil {
		return SessionVenue{}, err
	}
	if owner.VenueID != route.VenueID || owner.Exchange != int16(route.Exchange) ||
		owner.Environment != int16(route.Environment) || owner.Market != int16(route.Market) {
		return SessionVenue{}, fmt.Errorf("%w: Funding route does not match occurrence owner", ErrIntegrity)
	}
	return owner, nil
}

func incomePositionMode(mode int16) string {
	switch domain.PositionMode(mode) {
	case domain.PositionModeOneWay:
		return "ONE_WAY"
	case domain.PositionModeHedge:
		return "HEDGE"
	default:
		return ""
	}
}

func bindBacktestFundingFacts(
	owner SessionVenue,
	fact adapter.FundingFact,
	positionMode string,
	positionLegs []adapter.FundingPositionLeg,
) (adapter.FundingFact, string, []adapter.FundingPositionLeg, error) {
	fact.Symbol = canonicalFundingIdentifier(fact.Symbol)
	fact.SettlementAsset = canonicalFundingIdentifier(fact.SettlementAsset)
	positionMode = canonicalFundingMode(positionMode)
	authoritativePositionMode := incomePositionMode(owner.PositionMode)
	authoritativeMarginMode := incomeMarginMode(owner.MarginMode)
	if fact.Symbol == "" || fact.SettlementAsset == "" || positionMode == "" ||
		positionMode != authoritativePositionMode || authoritativeMarginMode == "" {
		return adapter.FundingFact{}, "", nil, fmt.Errorf("%w: Backtest Funding facts do not match Venue modes", ErrIntegrity)
	}

	canonicalLegs := make([]adapter.FundingPositionLeg, 0, len(positionLegs))
	seen := make(map[string]struct{}, len(positionLegs))
	for _, leg := range positionLegs {
		leg.Symbol = canonicalFundingIdentifier(leg.Symbol)
		leg.PositionSide = canonicalFundingIdentifier(leg.PositionSide)
		leg.MarginMode = strings.ToLower(strings.TrimSpace(leg.MarginMode))
		if leg.Symbol != fact.Symbol || leg.MarginMode != authoritativeMarginMode {
			return adapter.FundingFact{}, "", nil, fmt.Errorf("%w: Backtest Funding leg does not match Venue route", ErrIntegrity)
		}
		switch positionMode {
		case "ONE_WAY":
			if leg.PositionSide != "BOTH" {
				return adapter.FundingFact{}, "", nil, fmt.Errorf("%w: Backtest Funding position side does not match ONE_WAY mode", ErrIntegrity)
			}
		case "HEDGE":
			if leg.PositionSide != "LONG" && leg.PositionSide != "SHORT" {
				return adapter.FundingFact{}, "", nil, fmt.Errorf("%w: Backtest Funding position side does not match HEDGE mode", ErrIntegrity)
			}
		default:
			return adapter.FundingFact{}, "", nil, fmt.Errorf("%w: invalid Backtest Funding position mode", ErrIntegrity)
		}
		key := leg.Symbol + "\x00" + leg.PositionSide
		if _, duplicate := seen[key]; duplicate {
			return adapter.FundingFact{}, "", nil, fmt.Errorf("%w: duplicate Backtest Funding position leg", ErrIntegrity)
		}
		seen[key] = struct{}{}
		canonicalLegs = append(canonicalLegs, leg)
	}
	if len(canonicalLegs) == 0 {
		return adapter.FundingFact{}, "", nil, fmt.Errorf("invalid Backtest Funding position legs")
	}
	return fact, positionMode, canonicalLegs, nil
}

func canonicalFundingIdentifier(value string) string {
	return strings.ToUpper(strings.TrimSpace(value))
}

func canonicalFundingMode(value string) string {
	value = canonicalFundingIdentifier(value)
	value = strings.ReplaceAll(value, "-", "_")
	value = strings.ReplaceAll(value, " ", "_")
	return value
}

func canonicalFundingSettlementIdentifiers(result adapter.FundingSettlementResult) adapter.FundingSettlementResult {
	for index := range result.Legs {
		result.Legs[index].Symbol = canonicalFundingIdentifier(result.Legs[index].Symbol)
		result.Legs[index].PositionSide = canonicalFundingIdentifier(result.Legs[index].PositionSide)
		result.Legs[index].MarginMode = strings.ToLower(strings.TrimSpace(result.Legs[index].MarginMode))
	}
	return result
}

func fundingSettlementKey(route adapter.Route, sessionID string, fact adapter.FundingFact) string {
	return fmt.Sprintf("funding:v1:%s:%d:%d:%d:%d:%s:%s:%d",
		sessionID, route.VenueID, route.Exchange, route.Environment, route.Market,
		canonicalFundingIdentifier(fact.Symbol), canonicalFundingIdentifier(fact.SettlementAsset), fact.FundingTime.UTC().UnixMilli())
}

func fundingCalculationDetails(fact adapter.FundingFact, result adapter.FundingSettlementResult) (json.RawMessage, error) {
	type detail struct {
		Symbol                  string `json:"symbol"`
		PositionSide            string `json:"position_side"`
		MarginMode              string `json:"margin_mode"`
		SignedQtyDecimal        string `json:"signed_qty_decimal"`
		FundingRateDecimal      string `json:"funding_rate_decimal"`
		MarkPriceDecimal        string `json:"mark_price_decimal"`
		CalculatedAmountDecimal string `json:"calculated_amount_decimal"`
		AppliedAmountDecimal    string `json:"applied_amount_decimal"`
		CalculatorVersion       string `json:"calculator_version"`
	}
	details := make([]detail, 0, len(result.Legs))
	for _, leg := range result.Legs {
		details = append(details, detail{
			Symbol: leg.Symbol, PositionSide: leg.PositionSide, MarginMode: leg.MarginMode,
			SignedQtyDecimal: leg.SignedQtyDecimal, FundingRateDecimal: fact.FundingRateDecimal,
			MarkPriceDecimal: fact.MarkPriceDecimal, CalculatedAmountDecimal: leg.CalculatedAmountDecimal,
			AppliedAmountDecimal: leg.AppliedAmountDecimal, CalculatorVersion: result.CalculatorVersion,
		})
	}
	raw, err := json.Marshal(details)
	return json.RawMessage(raw), err
}
