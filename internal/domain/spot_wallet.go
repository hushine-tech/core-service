package domain

import (
	"fmt"
	"math/big"
	"strings"
)

// Validate rejects non-canonical Spot wallet facts. Asset codes and exact
// decimal spellings are preserved as authored; validation never normalizes or
// merges them.
func (w SpotWallet) Validate() error {
	seen := make(map[string]struct{}, len(w.Assets))
	for index, asset := range w.Assets {
		if !isBinanceAssetCode(asset.Asset) {
			return fmt.Errorf("spot asset %d has invalid Binance asset code %q", index, asset.Asset)
		}
		if _, duplicate := seen[asset.Asset]; duplicate {
			return fmt.Errorf("spot wallet contains duplicate asset %s", asset.Asset)
		}
		seen[asset.Asset] = struct{}{}

		if _, err := ParseSpotDecimal(asset.FreeDecimal); err != nil {
			return fmt.Errorf("spot asset %s free_decimal: %w", asset.Asset, err)
		}
		if _, err := ParseSpotDecimal(asset.LockedDecimal); err != nil {
			return fmt.Errorf("spot asset %s locked_decimal: %w", asset.Asset, err)
		}
		if asset.AvgEntryPriceDecimal != "" {
			if _, err := ParseSpotDecimal(asset.AvgEntryPriceDecimal); err != nil {
				return fmt.Errorf("spot asset %s avg_entry_price_decimal: %w", asset.Asset, err)
			}
		}
		if asset.PriceDecimal != nil {
			if _, err := ParseSpotDecimal(*asset.PriceDecimal); err != nil {
				return fmt.Errorf("spot asset %s price_decimal: %w", asset.Asset, err)
			}
		}
	}
	return nil
}

func isBinanceAssetCode(asset string) bool {
	if asset == "" {
		return false
	}
	for _, char := range asset {
		if (char < 'A' || char > 'Z') && (char < '0' || char > '9') {
			return false
		}
	}
	return true
}

// ParseSpotDecimal validates one canonical numeric(38,18) Spot value and
// returns its exact rational representation for local calculations.
func ParseSpotDecimal(raw string) (*big.Rat, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return nil, fmt.Errorf("decimal must be a finite non-negative plain value")
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 || parts[0] == "" || len(parts) == 2 && parts[1] == "" {
		return nil, fmt.Errorf("decimal must be a finite non-negative plain value")
	}
	for _, part := range parts {
		for _, char := range part {
			if char < '0' || char > '9' {
				return nil, fmt.Errorf("decimal must be a finite non-negative plain value")
			}
		}
	}
	integerDigits := strings.TrimLeft(parts[0], "0")
	if integerDigits == "" {
		integerDigits = "0"
	}
	if len(integerDigits) > 20 {
		return nil, fmt.Errorf("decimal has %d integer digits; maximum is 20", len(integerDigits))
	}
	fractionDigits := 0
	if len(parts) == 2 {
		fractionDigits = len(parts[1])
	}
	if fractionDigits > 18 {
		return nil, fmt.Errorf("decimal has %d fractional digits; maximum is 18", fractionDigits)
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok {
		return nil, fmt.Errorf("decimal must be a finite non-negative plain value")
	}
	return value, nil
}
