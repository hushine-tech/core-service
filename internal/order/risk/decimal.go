package risk

import (
	"errors"
	"fmt"
	"math/big"
	"strings"
)

var ErrDecimalOutOfRange = errors.New("decimal is outside the supported numeric(38,18) range")

func CanonicalUnsignedDecimal(exact string) (string, error) {
	if err := validateNumeric38Scale18(exact); err != nil {
		return "", fmt.Errorf("%w: %v", ErrDecimalOutOfRange, err)
	}
	return exact, nil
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
