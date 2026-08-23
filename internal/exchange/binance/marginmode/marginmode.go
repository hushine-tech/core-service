// Package marginmode canonicalizes Binance Futures margin-mode response values.
package marginmode

import (
	"errors"
	"strings"
)

var ErrUnsupportedFuturesMarginMode = errors.New("unsupported Binance Futures margin mode")

// NormalizeFutures converts Binance Futures' external margin-mode spellings
// into the canonical values consumed by strategy and runtime code.
func NormalizeFutures(value string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "crossed", "cross":
		return "cross", nil
	case "isolated":
		return "isolated", nil
	default:
		return "", ErrUnsupportedFuturesMarginMode
	}
}
