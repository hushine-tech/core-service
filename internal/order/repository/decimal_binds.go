package repository

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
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

func orderDecimalBinds(order Order) ([]any, error) {
	orig, err := validatedExactDecimal(order.OrigQtyDecimal, "orig_qty")
	if err != nil {
		return nil, err
	}
	executed, err := validatedExactDecimal(order.ExecutedQtyDecimal, "executed_qty")
	if err != nil {
		return nil, err
	}
	remaining, err := validatedExactDecimal(order.RemainingQtyDecimal, "remaining_qty")
	if err != nil {
		return nil, err
	}
	average, err := validatedExactDecimal(order.AvgPriceDecimal, "avg_price")
	if err != nil {
		return nil, err
	}
	var price any
	if order.PriceDecimal != nil {
		price, err = validatedExactDecimal(*order.PriceDecimal, "price")
	}
	if err != nil {
		return nil, err
	}
	cumulativeQuote, err := validatedExactDecimal(order.CumulativeQuoteQtyDecimal, "cumulative_quote_qty")
	if err != nil {
		return nil, err
	}
	return []any{orig, executed, remaining, average, price, cumulativeQuote}, nil
}

func recoveryOrderStateDecimalBinds(state lifecycle.OrderState) ([]any, error) {
	return orderDecimalBinds(Order{
		OrigQtyDecimal:            state.OrigQtyDecimal,
		ExecutedQtyDecimal:        state.ExecutedQtyDecimal,
		RemainingQtyDecimal:       state.RemainingQtyDecimal,
		AvgPriceDecimal:           state.AvgPriceDecimal,
		PriceDecimal:              state.PriceDecimal,
		CumulativeQuoteQtyDecimal: state.CumulativeQuoteQtyDecimal,
	})
}

func orderFillDecimalBinds(fill OrderFill) ([]any, error) {
	qty, err := validatedExactDecimal(fill.QtyDecimal, "fill_qty")
	if err != nil {
		return nil, err
	}
	price, err := validatedExactDecimal(fill.FillPriceDecimal, "fill_price")
	if err != nil {
		return nil, err
	}
	fee, err := validatedExactDecimal(fill.FeeDecimal, "fill_fee")
	if err != nil {
		return nil, err
	}
	quote, err := validatedExactDecimal(fill.QuoteQtyDecimal, "quote_qty")
	if err != nil {
		return nil, err
	}
	return []any{qty, price, fee, quote}, nil
}

func validatedExactDecimal(raw, field string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", fmt.Errorf("%s exact decimal is required", field)
	}
	value, err := orderrisk.CanonicalUnsignedDecimal(raw)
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
	qty, err := validatedExactDecimal(qty, "requested_qty")
	if err != nil {
		return err
	}
	item.RequestedQtyDecimal = qty
	item.RequestedPriceDecimal = nil
	if price.Valid {
		priceValue, err := validatedExactDecimal(price.String, "requested_price")
		if err != nil {
			return err
		}
		item.RequestedPriceDecimal = cloneDecimalString(priceValue)
	}
	return nil
}

func assignAttemptDecimals(item *OrderAttempt, qty string, price sql.NullString, mark string) error {
	intent := OrderIntent{}
	if err := assignIntentDecimals(&intent, qty, price); err != nil {
		return err
	}
	mark, err := validatedExactDecimal(mark, "mark_price")
	if err != nil {
		return err
	}
	item.RequestedQtyDecimal = intent.RequestedQtyDecimal
	item.RequestedPriceDecimal = intent.RequestedPriceDecimal
	item.MarkPriceDecimal = mark
	return nil
}

func assignOrderDecimals(item *Order, orig, executed, remaining, average string, price, cumulativeQuote sql.NullString) error {
	values := []struct {
		raw   string
		field string
		set   func(string)
	}{
		{orig, "orig_qty", func(raw string) { item.OrigQtyDecimal = raw }},
		{executed, "executed_qty", func(raw string) { item.ExecutedQtyDecimal = raw }},
		{remaining, "remaining_qty", func(raw string) { item.RemainingQtyDecimal = raw }},
		{average, "avg_price", func(raw string) { item.AvgPriceDecimal = raw }},
	}
	for _, value := range values {
		canonical, err := validatedExactDecimal(value.raw, value.field)
		if err != nil {
			return err
		}
		value.set(canonical)
	}
	item.PriceDecimal = nil
	if price.Valid {
		canonical, err := validatedExactDecimal(price.String, "price")
		if err != nil {
			return err
		}
		item.PriceDecimal = cloneDecimalString(canonical)
	}
	if !cumulativeQuote.Valid {
		return fmt.Errorf("cumulative_quote_qty exact decimal is required")
	}
	canonical, err := validatedExactDecimal(cumulativeQuote.String, "cumulative_quote_qty")
	if err != nil {
		return err
	}
	item.CumulativeQuoteQtyDecimal = canonical
	return nil
}

func assignFillDecimals(item *OrderFill, qty, price, fee, quote string) error {
	values := []struct {
		raw   string
		field string
		set   func(string)
	}{
		{qty, "fill_qty", func(raw string) { item.QtyDecimal = raw }},
		{price, "fill_price", func(raw string) { item.FillPriceDecimal = raw }},
		{fee, "fill_fee", func(raw string) { item.FeeDecimal = raw }},
		{quote, "quote_qty", func(raw string) { item.QuoteQtyDecimal = raw }},
	}
	for _, value := range values {
		canonical, err := validatedExactDecimal(value.raw, value.field)
		if err != nil {
			return err
		}
		value.set(canonical)
	}
	return nil
}

func cloneDecimalString(raw string) *string {
	value := raw
	return &value
}
