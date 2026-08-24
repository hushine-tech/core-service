package binance

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"

	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func parseExactBinanceDecimal(raw, field string, positive bool) (string, float64, *big.Rat, error) {
	normalized, err := orderrisk.CanonicalUnsignedDecimal(raw)
	if err != nil {
		return "", 0, nil, fmt.Errorf("invalid %s: %w", field, err)
	}
	display, err := strconv.ParseFloat(normalized, 64)
	if err != nil {
		return "", 0, nil, fmt.Errorf("invalid %s: %w", field, err)
	}
	value, ok := new(big.Rat).SetString(normalized)
	if !ok || value.Sign() < 0 || positive && value.Sign() == 0 {
		return "", 0, nil, fmt.Errorf("invalid %s", field)
	}
	return normalized, display, value, nil
}

func exactDecimalSubtract(left, right *big.Rat, field string) (string, float64, error) {
	value := new(big.Rat).Sub(left, right)
	if value.Sign() < 0 {
		return "", 0, fmt.Errorf("invalid %s: negative result", field)
	}
	return exactDecimalFromRat(value, field)
}

func exactDecimalMultiply(left, right *big.Rat, field string) (string, float64, error) {
	return exactDecimalFromRat(new(big.Rat).Mul(left, right), field)
}

func exactDecimalAdd(left, right *big.Rat, field string) (string, float64, *big.Rat, error) {
	value := new(big.Rat).Add(left, right)
	exact, display, err := exactDecimalFromRat(value, field)
	return exact, display, value, err
}

func exactDecimalQuotient(numerator, denominator *big.Rat, field string) (string, float64, error) {
	if denominator.Sign() <= 0 {
		return "", 0, fmt.Errorf("invalid %s denominator", field)
	}
	value := new(big.Rat).Quo(numerator, denominator)
	if exact, display, err := exactDecimalFromRat(value, field); err == nil {
		return exact, display, nil
	}
	// Average price is a derived field and may be a repeating rational. Keep
	// all authoritative cumulative/executed facts unchanged and derive its
	// numeric(38,18) representation using rational rounding, never float math.
	rounded := strings.TrimRight(strings.TrimRight(value.FloatString(18), "0"), ".")
	if rounded == "" {
		rounded = "0"
	}
	normalized, err := orderrisk.CanonicalUnsignedDecimal(rounded)
	if err != nil {
		return "", 0, fmt.Errorf("invalid %s: %w", field, err)
	}
	display, err := strconv.ParseFloat(normalized, 64)
	if err != nil {
		return "", 0, fmt.Errorf("invalid %s: %w", field, err)
	}
	return normalized, display, nil
}

func exactDecimalFromRat(value *big.Rat, field string) (string, float64, error) {
	if value == nil || value.Sign() < 0 {
		return "", 0, fmt.Errorf("invalid %s", field)
	}
	for scale := 0; scale <= 18; scale++ {
		scaled := new(big.Rat).Mul(value, new(big.Rat).SetInt(pow10(scale)))
		if !scaled.IsInt() {
			continue
		}
		raw := formatScaledInteger(scaled.Num(), scale)
		normalized, err := orderrisk.CanonicalUnsignedDecimal(raw)
		if err != nil {
			return "", 0, fmt.Errorf("invalid %s: %w", field, err)
		}
		display, err := strconv.ParseFloat(normalized, 64)
		if err != nil {
			return "", 0, fmt.Errorf("invalid %s: %w", field, err)
		}
		return normalized, display, nil
	}
	return "", 0, fmt.Errorf("invalid %s: exact value exceeds 18 decimal places", field)
}

func pow10(scale int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
}

func formatScaledInteger(value *big.Int, scale int) string {
	digits := value.String()
	if scale == 0 {
		return digits
	}
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale-len(digits)+1) + digits
	}
	point := len(digits) - scale
	result := digits[:point] + "." + digits[point:]
	result = strings.TrimRight(result, "0")
	result = strings.TrimRight(result, ".")
	if result == "" {
		return "0"
	}
	return result
}

func stringPointerValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func stringPointer(value string) *string {
	copyValue := value
	return &copyValue
}

func firstError(values ...error) error {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func exactDecimalText(value *big.Rat) string {
	if value == nil {
		return ""
	}
	exact, _, err := exactDecimalFromRat(value, "decimal")
	if err != nil {
		return value.RatString()
	}
	return exact
}
