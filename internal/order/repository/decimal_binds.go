package repository

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func orderIntentDecimalBinds(intent OrderIntent) ([]any, error) {
	qty, err := validatedExactDecimal(intent.RequestedQtyDecimal, "requested_qty")
	if err != nil {
		return nil, err
	}
	price, err := nullableExactDecimal(intent.RequestedPriceDecimal, "requested_price")
	if err != nil {
		return nil, err
	}
	return []any{qty, price}, nil
}

func orderAttemptDecimalBinds(attempt OrderAttempt) ([]any, error) {
	intentBinds, err := orderIntentDecimalBinds(OrderIntent{
		RequestedQtyDecimal:   attempt.RequestedQtyDecimal,
		RequestedPriceDecimal: attempt.RequestedPriceDecimal,
	})
	if err != nil {
		return nil, err
	}
	mark, err := validatedExactDecimal(attempt.MarkPriceDecimal, "mark_price")
	if err != nil {
		return nil, err
	}
	return append(intentBinds, mark), nil
}

func validatedExactDecimal(raw, field string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", fmt.Errorf("%s exact decimal is required", field)
	}
	value, _, err := orderrisk.NormalizeAuthoritativeDecimal(raw, true, 0, false)
	if err != nil {
		return "", fmt.Errorf("%s: %w", field, err)
	}
	return value, nil
}

func nullableExactDecimal(raw *string, field string) (any, error) {
	if raw == nil {
		return nil, nil
	}
	return validatedExactDecimal(*raw, field)
}

func assignIntentDecimals(item *OrderIntent, qty string, price sql.NullString) error {
	qtyDisplay, err := exactDecimalDisplay(qty, "requested_qty")
	if err != nil {
		return err
	}
	item.RequestedQtyDecimal = qty
	item.RequestedQty = qtyDisplay
	item.RequestedPrice = 0
	item.RequestedPriceDecimal = nil
	if price.Valid {
		priceDisplay, err := exactDecimalDisplay(price.String, "requested_price")
		if err != nil {
			return err
		}
		item.RequestedPriceDecimal = cloneDecimalString(price.String)
		item.RequestedPrice = priceDisplay
	}
	return nil
}

func assignAttemptDecimals(item *OrderAttempt, qty string, price sql.NullString, mark string) error {
	intent := OrderIntent{}
	if err := assignIntentDecimals(&intent, qty, price); err != nil {
		return err
	}
	markDisplay, err := exactDecimalDisplay(mark, "mark_price")
	if err != nil {
		return err
	}
	item.RequestedQtyDecimal = intent.RequestedQtyDecimal
	item.RequestedQty = intent.RequestedQty
	item.RequestedPriceDecimal = intent.RequestedPriceDecimal
	item.RequestedPrice = intent.RequestedPrice
	item.MarkPriceDecimal = mark
	item.MarkPrice = markDisplay
	return nil
}

func exactDecimalDisplay(raw, field string) (float64, error) {
	if _, _, err := orderrisk.NormalizeAuthoritativeDecimal(raw, true, 0, false); err != nil {
		return 0, fmt.Errorf("%s: %w", field, err)
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s display value: %w", field, err)
	}
	return value, nil
}

func cloneDecimalString(raw string) *string {
	value := raw
	return &value
}
