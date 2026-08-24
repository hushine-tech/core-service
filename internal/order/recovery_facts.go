package order

import (
	"fmt"
	"math/big"
	"strings"
	"time"
)

// RecoveryOrderFacts and RecoveryFillFacts are the exchange-authored facts that
// must be complete before an execution or recovery result can become canonical.
type RecoveryExpectedFacts struct {
	ExchangeOrderID string
	ClientOrderID   string
	Symbol          string
	Side            string
	OrigQtyDecimal  string
}

type RecoveryOrderFacts struct {
	ExchangeOrderID           string
	ClientOrderID             string
	Symbol                    string
	Side                      string
	Status                    string
	OrigQtyDecimal            string
	ExecutedQtyDecimal        string
	RemainingQtyDecimal       string
	AvgPriceDecimal           string
	PriceDecimal              *string
	CumulativeQuoteQtyDecimal string
}

type RecoveryFillFacts struct {
	ExchangeTradeID  string
	ExchangeOrderID  string
	Symbol           string
	QtyDecimal       string
	FillPriceDecimal string
	FeeDecimal       string
	QuoteQtyDecimal  string
	FeeAsset         string
	FeeMissing       bool
	TradeTime        time.Time
}

func ValidateRecoveryCompleteness(expected RecoveryExpectedFacts, state RecoveryOrderFacts, fills []RecoveryFillFacts) error {
	orig, err := validateRecoveryOrderIdentity(expected, state)
	if err != nil {
		return err
	}
	executed, err := recoveryDecimal(state.ExecutedQtyDecimal, "executed quantity")
	if err != nil || executed.Cmp(orig) > 0 {
		return fmt.Errorf("executed quantity must be an exact decimal no greater than original quantity")
	}
	remaining, err := recoveryDecimal(state.RemainingQtyDecimal, "remaining quantity")
	if err != nil || new(big.Rat).Add(new(big.Rat).Set(executed), remaining).Cmp(orig) != 0 {
		return fmt.Errorf("executed quantity plus remaining quantity must equal original quantity")
	}
	average, err := recoveryDecimal(state.AvgPriceDecimal, "average price")
	if err != nil || (executed.Sign() > 0 && average.Sign() <= 0) {
		return fmt.Errorf("average price must be positive for an executed order")
	}
	cumulativeQuote, err := recoveryDecimal(state.CumulativeQuoteQtyDecimal, "cumulative quote quantity")
	if err != nil || (executed.Sign() > 0 && cumulativeQuote.Sign() <= 0) {
		return fmt.Errorf("cumulative quote quantity must be positive for an executed order")
	}
	if state.PriceDecimal != nil {
		price, err := recoveryDecimal(*state.PriceDecimal, "order price")
		if err != nil || price.Sign() <= 0 {
			return fmt.Errorf("present order price must be a positive exact decimal")
		}
	}

	totalQty := new(big.Rat)
	totalQuote := new(big.Rat)
	tradeIDs := make(map[string]struct{}, len(fills))
	for index, fill := range fills {
		tradeID := strings.TrimSpace(fill.ExchangeTradeID)
		if tradeID == "" {
			return fmt.Errorf("fill[%d] exchange trade identity is required", index)
		}
		if _, duplicate := tradeIDs[tradeID]; duplicate {
			return fmt.Errorf("fill[%d] duplicate exchange trade identity %q", index, tradeID)
		}
		tradeIDs[tradeID] = struct{}{}
		if strings.TrimSpace(fill.ExchangeOrderID) != strings.TrimSpace(state.ExchangeOrderID) {
			return fmt.Errorf("fill[%d] exchange order identity does not match order", index)
		}
		if !strings.EqualFold(strings.TrimSpace(fill.Symbol), strings.TrimSpace(state.Symbol)) {
			return fmt.Errorf("fill[%d] symbol does not match order", index)
		}
		if fill.TradeTime.IsZero() || fill.TradeTime.UnixMilli() <= 0 {
			return fmt.Errorf("fill[%d] trade time must be positive exchange time", index)
		}
		qty, err := recoveryDecimal(fill.QtyDecimal, "fill quantity")
		if err != nil || qty.Sign() <= 0 {
			return fmt.Errorf("fill[%d] quantity must be a positive exact decimal", index)
		}
		price, err := recoveryDecimal(fill.FillPriceDecimal, "fill price")
		if err != nil || price.Sign() <= 0 {
			return fmt.Errorf("fill[%d] price must be a positive exact decimal", index)
		}
		quote, err := recoveryDecimal(fill.QuoteQtyDecimal, "fill quote quantity")
		if err != nil || quote.Sign() <= 0 {
			return fmt.Errorf("fill[%d] quote quantity must be a positive exact decimal", index)
		}
		fee, err := recoveryDecimal(fill.FeeDecimal, "fill fee")
		if err != nil || fill.FeeMissing {
			return fmt.Errorf("fill[%d] fee must be a present unsigned exact decimal", index)
		}
		if fee.Sign() > 0 && strings.TrimSpace(fill.FeeAsset) == "" {
			return fmt.Errorf("fill[%d] fee asset is required for nonzero fee", index)
		}
		totalQty.Add(totalQty, new(big.Rat).Abs(qty))
		totalQuote.Add(totalQuote, quote)
	}
	if totalQty.Cmp(executed) != 0 {
		return fmt.Errorf("fill quantity total %s does not equal executed quantity %s", totalQty.RatString(), executed.RatString())
	}
	if totalQuote.Cmp(cumulativeQuote) != 0 {
		return fmt.Errorf("fill quote total %s does not equal cumulative quote quantity %s", totalQuote.RatString(), cumulativeQuote.RatString())
	}
	return nil
}

// ValidateRecoveryOrderIdentity validates exchange-authored order identity and
// the expected immutable order facts before an exchange order ID is trusted.
func ValidateRecoveryOrderIdentity(expected RecoveryExpectedFacts, state RecoveryOrderFacts) error {
	_, err := validateRecoveryOrderIdentity(expected, state)
	return err
}

func validateRecoveryOrderIdentity(expected RecoveryExpectedFacts, state RecoveryOrderFacts) (*big.Rat, error) {
	if strings.TrimSpace(state.ExchangeOrderID) == "" {
		return nil, fmt.Errorf("exchange order identity is required")
	}
	if expected.ExchangeOrderID != "" && strings.TrimSpace(state.ExchangeOrderID) != strings.TrimSpace(expected.ExchangeOrderID) {
		return nil, fmt.Errorf("exchange order identity does not match expected order")
	}
	if expected.ClientOrderID != "" && strings.TrimSpace(state.ClientOrderID) != strings.TrimSpace(expected.ClientOrderID) {
		return nil, fmt.Errorf("client order identity does not match expected order")
	}
	if strings.TrimSpace(state.Symbol) == "" {
		return nil, fmt.Errorf("order symbol is required")
	}
	if expected.Symbol != "" && !strings.EqualFold(strings.TrimSpace(state.Symbol), strings.TrimSpace(expected.Symbol)) {
		return nil, fmt.Errorf("order symbol does not match expected order")
	}
	if !isRecoverySide(state.Side) {
		return nil, fmt.Errorf("order side is required and must be BUY or SELL")
	}
	if expected.Side != "" && !strings.EqualFold(strings.TrimSpace(state.Side), strings.TrimSpace(expected.Side)) {
		return nil, fmt.Errorf("order side does not match expected order")
	}
	if !isRecoveryStatus(state.Status) {
		return nil, fmt.Errorf("order status is required and must be supported")
	}
	orig, err := recoveryDecimal(state.OrigQtyDecimal, "original quantity")
	if err != nil || orig.Sign() <= 0 {
		return nil, fmt.Errorf("original quantity must be a positive exact decimal")
	}
	if expected.OrigQtyDecimal != "" {
		expectedOrig, expectedErr := recoveryDecimal(expected.OrigQtyDecimal, "expected original quantity")
		if expectedErr != nil || orig.Cmp(expectedOrig) != 0 {
			return nil, fmt.Errorf("original quantity does not match expected order")
		}
	}
	return orig, nil
}

func isRecoverySide(side string) bool {
	switch strings.ToUpper(strings.TrimSpace(side)) {
	case "BUY", "SELL":
		return true
	default:
		return false
	}
}

func isRecoveryStatus(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "NEW", "PARTIALLY_FILLED", "FILLED", "CANCELED", "PENDING_CANCEL", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH":
		return true
	default:
		return false
	}
}

func recoveryDecimal(raw, label string) (*big.Rat, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return nil, fmt.Errorf("invalid %s: decimal must be an unsigned plain value", label)
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 || parts[0] == "" || (len(parts) == 2 && parts[1] == "") {
		return nil, fmt.Errorf("invalid %s: decimal must be an unsigned plain value", label)
	}
	for _, part := range parts {
		for _, char := range part {
			if char < '0' || char > '9' {
				return nil, fmt.Errorf("invalid %s: decimal must be an unsigned plain value", label)
			}
		}
	}
	integer := strings.TrimLeft(parts[0], "0")
	if integer == "" {
		integer = "0"
	}
	if len(integer) > 20 {
		return nil, fmt.Errorf("invalid %s: decimal has %d integer digits; maximum is 20", label, len(integer))
	}
	if len(parts) == 2 && len(parts[1]) > 18 {
		return nil, fmt.Errorf("invalid %s: decimal has %d fractional digits; maximum is 18", label, len(parts[1]))
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok {
		return nil, fmt.Errorf("invalid %s", label)
	}
	return value, nil
}
