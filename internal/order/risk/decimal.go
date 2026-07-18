package risk

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

var (
	ErrDecimalConflict   = errors.New("exact and legacy decimal values conflict")
	ErrDecimalOutOfRange = errors.New("decimal is outside the supported numeric(38,18) range")
)

// NormalizeAuthoritativeDecimal chooses one lossless business value at the
// protocol boundary. When an exact value is supplied, the legacy float is only
// a compatibility display value and may be omitted. When it is not supplied,
// the legacy value is converted exactly once and never becomes authoritative
// again downstream.
func NormalizeAuthoritativeDecimal(exact string, exactPresent bool, legacy float64, legacyPresent bool) (string, float64, error) {
	if exactPresent {
		if err := validateNumeric38Scale18(exact); err != nil {
			return "", 0, fmt.Errorf("%w: %v", ErrDecimalOutOfRange, err)
		}
		display, err := strconv.ParseFloat(exact, 64)
		if err != nil || math.IsNaN(display) || math.IsInf(display, 0) {
			return "", 0, fmt.Errorf("%w: decimal cannot be represented as a compatibility double", ErrDecimalOutOfRange)
		}
		if legacyPresent {
			if math.IsNaN(legacy) || math.IsInf(legacy, 0) || math.Signbit(legacy) || legacy != display {
				return "", 0, ErrDecimalConflict
			}
		}
		return exact, display, nil
	}

	if !legacyPresent || math.IsNaN(legacy) || math.IsInf(legacy, 0) || math.Signbit(legacy) {
		return "", 0, fmt.Errorf("%w: a finite unsigned decimal is required", ErrDecimalOutOfRange)
	}
	value := strconv.FormatFloat(legacy, 'f', -1, 64)
	if err := validateNumeric38Scale18(value); err != nil {
		return "", 0, fmt.Errorf("%w: %v", ErrDecimalOutOfRange, err)
	}
	return value, legacy, nil
}

func DecimalIsZero(raw string) (bool, error) {
	value, err := parseUnsignedDecimal(raw)
	if err != nil {
		return false, err
	}
	return value.Sign() == 0, nil
}

func parseUnsignedDecimal(raw string) (*big.Rat, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return nil, fmt.Errorf("decimal must be an unsigned plain value")
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 || parts[0] == "" || (len(parts) == 2 && parts[1] == "") {
		return nil, fmt.Errorf("decimal must be an unsigned plain value")
	}
	for _, part := range parts {
		for _, char := range part {
			if char < '0' || char > '9' {
				return nil, fmt.Errorf("decimal must be an unsigned plain value")
			}
		}
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok || value.Sign() < 0 {
		return nil, fmt.Errorf("decimal must be an unsigned plain value")
	}
	return value, nil
}

func validateNumeric38Scale18(raw string) error {
	if _, err := parseUnsignedDecimal(raw); err != nil {
		return err
	}
	parts := strings.SplitN(raw, ".", 2)
	integer := strings.TrimLeft(parts[0], "0")
	if integer == "" {
		integer = "0"
	}
	if len(integer) > 20 {
		return fmt.Errorf("decimal has %d integer digits; maximum is 20", len(integer))
	}
	fractionDigits := 0
	if len(parts) == 2 {
		fractionDigits = len(parts[1])
	}
	if fractionDigits > 18 {
		return fmt.Errorf("decimal has %d fractional digits; maximum is 18", fractionDigits)
	}
	return nil
}

func decimalAligned(value, step string) (bool, error) {
	v, err := parseUnsignedDecimal(value)
	if err != nil {
		return false, err
	}
	s, err := parseUnsignedDecimal(step)
	if err != nil {
		return false, err
	}
	if s.Sign() == 0 {
		return true, nil
	}
	return new(big.Rat).Quo(v, s).IsInt(), nil
}

func decimalsEqual(left, right string) (bool, error) {
	l, err := parseUnsignedDecimal(left)
	if err != nil {
		return false, err
	}
	r, err := parseUnsignedDecimal(right)
	if err != nil {
		return false, err
	}
	return l.Cmp(r) == 0, nil
}
