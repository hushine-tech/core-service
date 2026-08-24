package order

import (
	"fmt"
	"math/big"
	"strings"
)

// RecoveryOrderFacts and RecoveryFillFacts are the exchange-authored facts that
// must be complete before an execution or recovery result can become canonical.
type RecoveryOrderFacts struct {
	ExchangeOrderID           string
	Symbol                    string
	OrigQtyDecimal            string
	ExecutedQtyDecimal        string
	RemainingQtyDecimal       string
	AvgPriceDecimal           string
	PriceDecimal              *string
	CumulativeQuoteQtyDecimal string
}

type RecoveryFillFacts struct {
	ExchangeTradeID  string
	QtyDecimal       string
	FillPriceDecimal string
	FeeDecimal       string
	QuoteQtyDecimal  string
	FeeAsset         string
	FeeMissing       bool
}

func ValidateRecoveryCompleteness(state RecoveryOrderFacts, fills []RecoveryFillFacts) error {
	if strings.TrimSpace(state.ExchangeOrderID) == "" {
		return fmt.Errorf("exchange order identity is required")
	}
	if strings.TrimSpace(state.Symbol) == "" {
		return fmt.Errorf("order symbol is required")
	}
	orig, err := recoveryDecimal(state.OrigQtyDecimal, "original quantity")
	if err != nil || orig.Sign() <= 0 {
		return fmt.Errorf("original quantity must be a positive exact decimal")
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
	for index, fill := range fills {
		if strings.TrimSpace(fill.ExchangeTradeID) == "" {
			return fmt.Errorf("fill[%d] exchange trade identity is required", index)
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
