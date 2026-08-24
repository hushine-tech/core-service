package repository

import (
	"fmt"
	"math/big"
	"strings"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func evaluateOrderStateTransition(currentStatus, currentExecuted, currentQuote string, next lifecycle.OrderState) (apply, repeat bool, err error) {
	currentStatus = normalizedOrderStateStatus(currentStatus)
	nextStatus := normalizedOrderStateStatus(next.Status)
	if nextStatus == "" {
		return false, false, nil
	}
	currentExecutedRat, err := lifecycleDecimalRat(currentExecuted, "current executed_qty")
	if err != nil {
		return false, false, err
	}
	nextExecutedRat, err := lifecycleDecimalRat(next.ExecutedQtyDecimal, "next executed_qty")
	if err != nil {
		return false, false, err
	}
	currentQuoteRat, err := lifecycleDecimalRat(currentQuote, "current cumulative_quote_qty")
	if err != nil {
		return false, false, err
	}
	nextQuoteRat, err := lifecycleDecimalRat(next.CumulativeQuoteQtyDecimal, "next cumulative_quote_qty")
	if err != nil {
		return false, false, err
	}
	if nextExecutedRat.Cmp(currentExecutedRat) < 0 || nextQuoteRat.Cmp(currentQuoteRat) < 0 {
		return false, false, nil
	}
	if isTerminalOrderState(currentStatus) && nextStatus != currentStatus {
		return false, false, nil
	}
	if currentStatus == "PARTIALLY_FILLED" && nextStatus == "NEW" {
		return false, false, nil
	}
	if currentStatus == nextStatus && nextExecutedRat.Cmp(currentExecutedRat) == 0 && nextQuoteRat.Cmp(currentQuoteRat) == 0 {
		return false, true, nil
	}
	return true, false, nil
}

func lifecycleDecimalRat(exact, field string) (*big.Rat, error) {
	value, ok := new(big.Rat).SetString(exact)
	if !ok || value.Sign() < 0 {
		return nil, fmt.Errorf("invalid %s: %q", field, exact)
	}
	return value, nil
}

func normalizedOrderStateStatus(status string) string {
	status = strings.ToUpper(strings.TrimSpace(status))
	if status == "CANCELLED" {
		return "CANCELED"
	}
	return status
}

func recoveryResolvedStatus(state lifecycle.OrderState) (string, error) {
	status := normalizedOrderStateStatus(state.Status)
	if status != "" {
		return status, nil
	}
	orig, err := lifecycleDecimalRat(state.OrigQtyDecimal, "recovery orig_qty")
	if err != nil {
		return "", err
	}
	remaining, err := lifecycleDecimalRat(state.RemainingQtyDecimal, "recovery remaining_qty")
	if err != nil {
		return "", err
	}
	if orig.Sign() > 0 && remaining.Sign() == 0 {
		return "FILLED", nil
	}
	return "", nil
}

func isTerminalOrderState(status string) bool {
	switch normalizedOrderStateStatus(status) {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED", "FAILED":
		return true
	default:
		return false
	}
}
