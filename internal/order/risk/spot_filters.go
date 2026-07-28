package risk

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

// ReviewSpotFacts evaluates one already-resolved Spot request against an
// immutable account snapshot and a freshly captured Binance risk-fact set.
// It is exported for the atomic stop-close planner so planning and ordinary
// PlaceOrder admission share the exact same filter implementation.
func ReviewSpotFacts(req ReviewRequest, snapshot Snapshot, facts SpotRiskFacts) Violation {
	return validateSpotRisk(req, snapshot, facts)
}

// ValidateSpotAdmissionMetadata enforces the product's trusted-metadata
// boundary without inferring facts from a symbol suffix. Core order admission
// invokes it before risk review; validateSpotRisk invokes it again as defense
// in depth.
func ValidateSpotAdmissionMetadata(
	symbol string,
	orderType string,
	metadata adapter.SpotSymbolRule,
) Violation {
	if !strings.EqualFold(
		strings.TrimSpace(metadata.Symbol),
		strings.TrimSpace(symbol),
	) ||
		strings.TrimSpace(metadata.BaseAsset) == "" ||
		strings.TrimSpace(metadata.QuoteAsset) == "" {
		return spotViolation(
			"SPOT_RISK_FACTS_UNAVAILABLE",
			"trusted Spot symbol metadata is missing or mismatched",
		)
	}
	if !strings.EqualFold(strings.TrimSpace(metadata.QuoteAsset), "USDT") {
		return spotViolation(
			"SPOT_QUOTE_UNSUPPORTED",
			"only USDT-quoted Spot symbols are supported",
		)
	}
	if !strings.EqualFold(strings.TrimSpace(metadata.Status), "TRADING") {
		return spotViolation(
			"SPOT_SYMBOL_NOT_TRADING",
			"Spot symbol is not in TRADING status",
		)
	}
	if !metadata.SpotTradingAllowed {
		return spotViolation(
			"SPOT_TRADING_DISABLED",
			"Spot trading is disabled for this symbol",
		)
	}
	orderType = strings.ToUpper(strings.TrimSpace(orderType))
	if orderType == "" {
		orderType = "MARKET"
	}
	if !containsFold(metadata.OrderTypes, orderType) {
		return spotViolation(
			"SPOT_ORDER_TYPE_UNSUPPORTED",
			fmt.Sprintf("Spot order type %s is unsupported for this symbol", orderType),
		)
	}
	return Violation{}
}

func validateSpotRisk(req ReviewRequest, snapshot Snapshot, facts SpotRiskFacts) Violation {
	metadata := facts.Metadata
	if violation := ValidateSpotAdmissionMetadata(
		req.Symbol,
		req.OrderType,
		metadata,
	); violation.Code != "" {
		return violation
	}
	if req.QtyDecimal == "" {
		return spotViolation("ORDER_DECIMAL_OUT_OF_RANGE", "exact quantity is required")
	}
	if effectiveDecimalScale(req.QtyDecimal) > int(metadata.BaseAssetPrecision) {
		return spotViolation("SPOT_ASSET_PRECISION", fmt.Sprintf("quantity exceeds %s precision", metadata.BaseAsset))
	}
	if req.PriceDecimal != nil && effectiveDecimalScale(*req.PriceDecimal) > int(metadata.QuoteAssetPrecision) {
		return spotViolation("SPOT_ASSET_PRECISION", fmt.Sprintf("price exceeds %s precision", metadata.QuoteAsset))
	}

	qty, err := parseUnsignedDecimal(req.QtyDecimal)
	if err != nil || qty.Sign() <= 0 {
		return spotViolation("ORDER_DECIMAL_OUT_OF_RANGE", "quantity must be a positive unsigned decimal")
	}
	price, priceRaw, violation := spotRiskPrice(req, facts)
	if violation.Code != "" {
		return violation
	}

	if strings.EqualFold(req.OrderType, "LIMIT") {
		if filter, ok := findSpotFilter(metadata.Filters, "PRICE_FILTER"); ok {
			if violation := validatePriceFilter(priceRaw, price, filter); violation.Code != "" {
				return violation
			}
		}
	}

	quantityFilterType := "LOT_SIZE"
	quantityFilter, quantityFilterFound := findSpotFilter(metadata.Filters, quantityFilterType)
	if strings.EqualFold(req.OrderType, "MARKET") {
		if marketFilter, ok := findSpotFilter(metadata.Filters, "MARKET_LOT_SIZE"); ok && quantityFilterEnabled(marketFilter) {
			quantityFilterType = "MARKET_LOT_SIZE"
			quantityFilter = marketFilter
			quantityFilterFound = true
		}
	}
	if !quantityFilterFound {
		return spotViolation("SPOT_RISK_FACTS_UNAVAILABLE", quantityFilterType+" is missing")
	}
	if violation := validateQuantityFilter(req.QtyDecimal, qty, quantityFilterType, quantityFilter); violation.Code != "" {
		return violation
	}

	notional := new(big.Rat).Mul(qty, price)
	for _, filter := range metadata.Filters {
		filterType := normalizedFilterType(filter.FilterType)
		switch filterType {
		case "", "PRICE_FILTER", "LOT_SIZE", "MARKET_LOT_SIZE":
			continue
		}
		if violation := validateSpotSymbolFilter(req, snapshot, facts, filter, qty, price, notional); violation.Code != "" {
			return violation
		}
	}
	for _, filter := range facts.ExchangeFilters {
		if violation := validateSpotScopedFilter(req, facts, filter, false); violation.Code != "" {
			return violation
		}
	}
	for _, filter := range facts.SymbolFilters {
		if violation := validateSpotScopedFilter(req, facts, filter, true); violation.Code != "" {
			return violation
		}
	}
	for _, filter := range facts.AssetFilters {
		if normalizedFilterType(filter.FilterType) != "MAX_ASSET" {
			return unsupportedSpotFilter(filter.FilterType)
		}
		limit, err := parseUnsignedDecimal(filter.Limit)
		if err != nil {
			return invalidSpotFacts("malformed MAX_ASSET limit")
		}
		asset := strings.ToUpper(strings.TrimSpace(filter.Asset))
		var value *big.Rat
		switch {
		case strings.EqualFold(asset, metadata.BaseAsset):
			value = qty
		case strings.EqualFold(asset, metadata.QuoteAsset):
			value = notional
		default:
			continue
		}
		if limit.Sign() > 0 && value.Cmp(limit) > 0 {
			return spotViolation("SPOT_MAX_ASSET", fmt.Sprintf("requested %s amount exceeds MAX_ASSET", asset))
		}
	}

	return validateSpotExactBalance(req, snapshot, metadata, qty, notional)
}

func spotRiskPrice(req ReviewRequest, facts SpotRiskFacts) (*big.Rat, string, Violation) {
	if strings.EqualFold(req.OrderType, "LIMIT") {
		if req.PriceDecimal == nil {
			return nil, "", spotViolation("PRICE_REQUIRED_FOR_RISK", "limit price is required")
		}
		price, err := parseUnsignedDecimal(*req.PriceDecimal)
		if err != nil || price.Sign() <= 0 {
			return nil, "", spotViolation("ORDER_DECIMAL_OUT_OF_RANGE", "price must be a positive unsigned decimal")
		}
		return price, *req.PriceDecimal, Violation{}
	}
	reference := strings.TrimSpace(facts.ReferencePriceDecimal)
	if reference == "" {
		return nil, "", spotViolation("SPOT_REFERENCE_PRICE_UNAVAILABLE", "trusted Spot reference price is unavailable")
	}
	price, err := parseUnsignedDecimal(reference)
	if err != nil || price.Sign() <= 0 {
		return nil, "", invalidSpotFacts("malformed Spot reference price")
	}
	return price, reference, Violation{}
}

func validatePriceFilter(raw string, price *big.Rat, filter adapter.SymbolFilter) Violation {
	if violation := validateDecimalBounds(price, filter.MinPrice, filter.MaxPrice, "SPOT_PRICE_FILTER", "price"); violation.Code != "" {
		return violation
	}
	if enabledDecimal(filter.TickSize) {
		aligned, err := decimalAligned(raw, filter.TickSize)
		if err != nil {
			return invalidSpotFacts("malformed PRICE_FILTER tickSize")
		}
		if !aligned {
			return spotViolation("SPOT_PRICE_FILTER", "price is not aligned to tickSize")
		}
	}
	return Violation{}
}

func validateQuantityFilter(raw string, qty *big.Rat, filterType string, filter adapter.SymbolFilter) Violation {
	code := "SPOT_LOT_SIZE"
	if filterType == "MARKET_LOT_SIZE" {
		code = "SPOT_MARKET_LOT_SIZE"
	}
	if violation := validateDecimalBounds(qty, filter.MinQty, filter.MaxQty, code, "quantity"); violation.Code != "" {
		return violation
	}
	if enabledDecimal(filter.StepSize) {
		aligned, err := decimalAligned(raw, filter.StepSize)
		if err != nil {
			return invalidSpotFacts("malformed " + filterType + " stepSize")
		}
		if !aligned {
			return spotViolation(code, "quantity is not aligned to stepSize")
		}
	}
	return Violation{}
}

func validateSpotSymbolFilter(req ReviewRequest, snapshot Snapshot, facts SpotRiskFacts, filter adapter.SymbolFilter, qty, price, notional *big.Rat) Violation {
	filterType := normalizedFilterType(filter.FilterType)
	switch filterType {
	case "MIN_NOTIONAL":
		if strings.EqualFold(req.OrderType, "MARKET") && !filter.ApplyToMarket {
			return Violation{}
		}
		return validateNotionalBound(notional, filter.MinNotional, "", "SPOT_MIN_NOTIONAL")
	case "NOTIONAL":
		min := filter.MinNotional
		max := filter.MaxNotional
		if strings.EqualFold(req.OrderType, "MARKET") {
			if !filter.ApplyMinToMarket {
				min = ""
			}
			if !filter.ApplyMaxToMarket {
				max = ""
			}
		}
		return validateNotionalBound(notional, min, max, "SPOT_NOTIONAL")
	case "PERCENT_PRICE":
		if !strings.EqualFold(req.OrderType, "LIMIT") {
			return Violation{}
		}
		return validatePercentPrice(price, facts.ReferencePriceDecimal, filter.MultiplierDown, filter.MultiplierUp, "SPOT_PERCENT_PRICE")
	case "PERCENT_PRICE_BY_SIDE":
		if !strings.EqualFold(req.OrderType, "LIMIT") {
			return Violation{}
		}
		down, up := filter.AskMultiplierDown, filter.AskMultiplierUp
		if strings.EqualFold(req.Side, "BUY") {
			down, up = filter.BidMultiplierDown, filter.BidMultiplierUp
		}
		return validatePercentPrice(price, facts.ReferencePriceDecimal, down, up, "SPOT_PERCENT_PRICE_BY_SIDE")
	case "MAX_POSITION":
		if !strings.EqualFold(req.Side, "BUY") || !enabledDecimal(filter.MaxPosition) {
			return Violation{}
		}
		maxPosition, err := parseUnsignedDecimal(filter.MaxPosition)
		if err != nil {
			return invalidSpotFacts("malformed MAX_POSITION")
		}
		position, violation := currentSpotPosition(snapshot, facts, facts.Metadata.BaseAsset, req.Symbol)
		if violation.Code != "" {
			return violation
		}
		position.Add(position, qty)
		if position.Cmp(maxPosition) > 0 {
			return spotViolation("SPOT_MAX_POSITION", "base balance plus open BUY quantity exceeds MAX_POSITION")
		}
		return Violation{}
	case "ICEBERG_PARTS", "TRAILING_DELTA", "MAX_NUM_ALGO_ORDERS", "MAX_NUM_ICEBERG_ORDERS", "MAX_NUM_ORDER_AMENDS", "MAX_NUM_ORDER_LISTS":
		return Violation{}
	case "MAX_NUM_ORDERS":
		return validateSpotOrderCount(facts, filter, true)
	default:
		return unsupportedSpotFilter(filterType)
	}
}

func validateSpotScopedFilter(_ ReviewRequest, facts SpotRiskFacts, filter adapter.SymbolFilter, symbolScoped bool) Violation {
	filterType := normalizedFilterType(filter.FilterType)
	switch filterType {
	case "MAX_NUM_ORDERS", "EXCHANGE_MAX_NUM_ORDERS":
		return validateSpotOrderCount(facts, filter, symbolScoped || filterType == "MAX_NUM_ORDERS")
	case "MAX_NUM_ALGO_ORDERS", "EXCHANGE_MAX_NUM_ALGO_ORDERS", "MAX_NUM_ICEBERG_ORDERS", "MAX_NUM_ORDER_AMENDS", "MAX_NUM_ORDER_LISTS":
		return Violation{}
	default:
		return unsupportedSpotFilter(filterType)
	}
}

func validateSpotOrderCount(facts SpotRiskFacts, filter adapter.SymbolFilter, symbolScoped bool) Violation {
	limit := filter.MaxNumOrders
	if limit == 0 {
		limit = filter.Limit
	}
	if limit <= 0 {
		return Violation{}
	}
	count := int64(0)
	for _, order := range facts.OpenOrders {
		if symbolScoped && !strings.EqualFold(strings.TrimSpace(order.Symbol), facts.Metadata.Symbol) {
			continue
		}
		count++
	}
	if count+1 > limit {
		return spotViolation("SPOT_MAX_NUM_ORDERS", "open order count exceeds admitted limit")
	}
	return Violation{}
}

func validateSpotExactBalance(req ReviewRequest, snapshot Snapshot, metadata adapter.SpotSymbolRule, qty, notional *big.Rat) Violation {
	if req.ReduceOnly && strings.EqualFold(req.Side, "BUY") {
		return spotViolation("SPOT_REDUCE_ONLY_BUY", "spot reduce_only only supports SELL")
	}
	if strings.EqualFold(req.Side, "SELL") {
		available, ok, err := exactBalance(snapshot, metadata.BaseAsset, false)
		if err != nil {
			return invalidSpotFacts(err.Error())
		}
		if !ok || available.Cmp(qty) < 0 {
			return spotViolation("INSUFFICIENT_UNLOCKED_QTY", fmt.Sprintf("available %s quantity is insufficient", metadata.BaseAsset))
		}
	}
	if strings.EqualFold(req.Side, "BUY") {
		available, ok, err := exactBalance(snapshot, metadata.QuoteAsset, false)
		if err != nil {
			return invalidSpotFacts(err.Error())
		}
		if !ok || available.Cmp(notional) < 0 {
			return spotViolation("INSUFFICIENT_QUOTE_BALANCE", fmt.Sprintf("available %s balance is insufficient", metadata.QuoteAsset))
		}
	}
	return Violation{}
}

func currentSpotPosition(snapshot Snapshot, facts SpotRiskFacts, baseAsset, symbol string) (*big.Rat, Violation) {
	available, _, err := exactBalance(snapshot, baseAsset, false)
	if err != nil {
		return nil, invalidSpotFacts(err.Error())
	}
	locked, _, err := exactBalance(snapshot, baseAsset, true)
	if err != nil {
		return nil, invalidSpotFacts(err.Error())
	}
	total := new(big.Rat).Add(available, locked)
	for _, order := range facts.OpenOrders {
		if !strings.EqualFold(order.Symbol, symbol) || !strings.EqualFold(order.Side, "BUY") {
			continue
		}
		orig, err := parseUnsignedDecimal(order.OrigQtyDecimal)
		if err != nil {
			return nil, invalidSpotFacts("malformed open order origQty")
		}
		executed, err := parseUnsignedDecimal(order.ExecutedQtyDecimal)
		if err != nil || executed.Cmp(orig) > 0 {
			return nil, invalidSpotFacts("malformed open order executedQty")
		}
		total.Add(total, new(big.Rat).Sub(orig, executed))
	}
	return total, Violation{}
}

func exactBalance(snapshot Snapshot, asset string, locked bool) (*big.Rat, bool, error) {
	asset = strings.ToUpper(strings.TrimSpace(asset))
	for _, balance := range snapshot.Balances {
		if !strings.EqualFold(strings.TrimSpace(balance.Asset), asset) {
			continue
		}
		raw := balance.AvailableDecimal
		compatibility := balance.Available
		if locked {
			raw = balance.LockedDecimal
			compatibility = balance.Locked
		}
		if raw == "" {
			raw = strconv.FormatFloat(compatibility, 'f', -1, 64)
		}
		value, err := parseUnsignedDecimal(raw)
		return value, true, err
	}
	return new(big.Rat), false, nil
}

func validateDecimalBounds(value *big.Rat, minRaw, maxRaw, code, label string) Violation {
	if enabledDecimal(minRaw) {
		min, err := parseUnsignedDecimal(minRaw)
		if err != nil {
			return invalidSpotFacts("malformed minimum " + label)
		}
		if value.Cmp(min) < 0 {
			return spotViolation(code, label+" is below minimum")
		}
	}
	if enabledDecimal(maxRaw) {
		max, err := parseUnsignedDecimal(maxRaw)
		if err != nil {
			return invalidSpotFacts("malformed maximum " + label)
		}
		if value.Cmp(max) > 0 {
			return spotViolation(code, label+" is above maximum")
		}
	}
	return Violation{}
}

func validateNotionalBound(notional *big.Rat, minRaw, maxRaw, code string) Violation {
	return validateDecimalBounds(notional, minRaw, maxRaw, code, "notional")
}

func validatePercentPrice(price *big.Rat, referenceRaw, downRaw, upRaw, code string) Violation {
	reference, err := parseUnsignedDecimal(referenceRaw)
	if err != nil || reference.Sign() <= 0 {
		return invalidSpotFacts("trusted percent-price reference is unavailable")
	}
	if enabledDecimal(downRaw) {
		down, err := parseUnsignedDecimal(downRaw)
		if err != nil || price.Cmp(new(big.Rat).Mul(reference, down)) < 0 {
			if err != nil {
				return invalidSpotFacts("malformed percent-price lower multiplier")
			}
			return spotViolation(code, "price is below percent-price lower bound")
		}
	}
	if enabledDecimal(upRaw) {
		up, err := parseUnsignedDecimal(upRaw)
		if err != nil || price.Cmp(new(big.Rat).Mul(reference, up)) > 0 {
			if err != nil {
				return invalidSpotFacts("malformed percent-price upper multiplier")
			}
			return spotViolation(code, "price is above percent-price upper bound")
		}
	}
	return Violation{}
}

func findSpotFilter(filters []adapter.SymbolFilter, filterType string) (adapter.SymbolFilter, bool) {
	for _, filter := range filters {
		if normalizedFilterType(filter.FilterType) == filterType {
			return filter, true
		}
	}
	return adapter.SymbolFilter{}, false
}

func quantityFilterEnabled(filter adapter.SymbolFilter) bool {
	return enabledDecimal(filter.MinQty) || enabledDecimal(filter.MaxQty) || enabledDecimal(filter.StepSize)
}

func enabledDecimal(raw string) bool {
	if strings.TrimSpace(raw) == "" {
		return false
	}
	value, err := parseUnsignedDecimal(raw)
	return err != nil || value.Sign() != 0
}

func effectiveDecimalScale(raw string) int {
	parts := strings.SplitN(raw, ".", 2)
	if len(parts) != 2 {
		return 0
	}
	return len(strings.TrimRight(parts[1], "0"))
}

func normalizedFilterType(filterType string) string {
	return strings.ToUpper(strings.TrimSpace(filterType))
}

func unsupportedSpotFilter(filterType string) Violation {
	filterType = normalizedFilterType(filterType)
	return spotViolation("SPOT_FILTER_UNSUPPORTED:"+filterType, "Spot filter is not classified: "+filterType)
}

func invalidSpotFacts(message string) Violation {
	return spotViolation("SPOT_RISK_FACTS_UNAVAILABLE", message)
}

func spotViolation(code, message string) Violation {
	return Violation{Code: code, Message: message}
}
