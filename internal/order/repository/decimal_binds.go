package repository

import (
	"database/sql"
	"fmt"
	"math/big"
	"strconv"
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
	orig, err := exactOrLegacyDecimal(order.OrigQtyDecimal, order.OrigQty, "orig_qty")
	if err != nil {
		return nil, err
	}
	executed, err := exactOrLegacyDecimal(order.ExecutedQtyDecimal, order.ExecutedQty, "executed_qty")
	if err != nil {
		return nil, err
	}
	remaining, err := exactOrLegacyDecimal(order.RemainingQtyDecimal, order.RemainingQty, "remaining_qty")
	if err != nil {
		return nil, err
	}
	average, err := exactOrLegacyDecimal(order.AvgPriceDecimal, order.AvgPrice, "avg_price")
	if err != nil {
		return nil, err
	}
	var price any
	if order.PriceDecimal != nil {
		price, err = validatedExactDecimal(*order.PriceDecimal, "price")
	} else if order.Price > 0 {
		price, err = exactOrLegacyDecimal("", order.Price, "price")
	}
	if err != nil {
		return nil, err
	}
	var cumulativeQuote any
	if order.CumulativeQuoteQtyDecimal != "" {
		cumulativeQuote, err = validatedExactDecimal(order.CumulativeQuoteQtyDecimal, "cumulative_quote_qty")
		if err != nil {
			return nil, err
		}
	}
	return []any{orig, executed, remaining, average, price, cumulativeQuote}, nil
}

func recoveryOrderStateDecimalBinds(state lifecycle.OrderState) ([]any, error) {
	return orderDecimalBinds(Order{
		OrigQty: state.OrigQty, OrigQtyDecimal: state.OrigQtyDecimal,
		ExecutedQty: state.ExecutedQty, ExecutedQtyDecimal: state.ExecutedQtyDecimal,
		RemainingQty: state.RemainingQty, RemainingQtyDecimal: state.RemainingQtyDecimal,
		AvgPrice: state.AvgPrice, AvgPriceDecimal: state.AvgPriceDecimal,
		Price: state.Price, PriceDecimal: state.PriceDecimal,
		CumulativeQuoteQtyDecimal: state.CumulativeQuoteQtyDecimal,
	})
}

func orderFillDecimalBinds(fill OrderFill) ([]any, error) {
	qty, err := exactOrLegacyDecimal(fill.QtyDecimal, fill.Qty, "fill_qty")
	if err != nil {
		return nil, err
	}
	price, err := exactOrLegacyDecimal(fill.FillPriceDecimal, fill.FillPrice, "fill_price")
	if err != nil {
		return nil, err
	}
	fee, err := exactOrLegacyDecimal(fill.FeeDecimal, fill.Fee, "fill_fee")
	if err != nil {
		return nil, err
	}
	quote := fill.QuoteQtyDecimal
	if quote == "" && fill.QuoteQty > 0 {
		quote, _, err = orderrisk.NormalizeAuthoritativeDecimal("", false, fill.QuoteQty, true)
	}
	if quote == "" {
		qtyRat, qtyOK := new(big.Rat).SetString(qty)
		priceRat, priceOK := new(big.Rat).SetString(price)
		if !qtyOK || !priceOK {
			return nil, fmt.Errorf("derive quote_qty from exact fill facts")
		}
		quote = strings.TrimRight(strings.TrimRight(new(big.Rat).Mul(qtyRat, priceRat).FloatString(18), "0"), ".")
	}
	quote, err = validatedExactDecimal(quote, "quote_qty")
	if err != nil {
		return nil, err
	}
	return []any{qty, price, fee, quote}, nil
}

func exactOrLegacyDecimal(exact string, legacy float64, field string) (string, error) {
	if exact != "" {
		return validatedExactDecimal(exact, field)
	}
	value, _, err := orderrisk.NormalizeAuthoritativeDecimal("", false, legacy, true)
	if err != nil {
		return "", fmt.Errorf("%s: %w", field, err)
	}
	return value, nil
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

func assignOrderDecimals(item *Order, orig, executed, remaining, average string, price, cumulativeQuote sql.NullString) error {
	values := []struct {
		raw   string
		field string
		set   func(string, float64)
	}{
		{orig, "orig_qty", func(raw string, display float64) { item.OrigQtyDecimal, item.OrigQty = raw, display }},
		{executed, "executed_qty", func(raw string, display float64) { item.ExecutedQtyDecimal, item.ExecutedQty = raw, display }},
		{remaining, "remaining_qty", func(raw string, display float64) { item.RemainingQtyDecimal, item.RemainingQty = raw, display }},
		{average, "avg_price", func(raw string, display float64) { item.AvgPriceDecimal, item.AvgPrice = raw, display }},
	}
	for _, value := range values {
		display, err := exactDecimalDisplay(value.raw, value.field)
		if err != nil {
			return err
		}
		value.set(value.raw, display)
	}
	item.Price = 0
	item.PriceDecimal = nil
	if price.Valid {
		display, err := exactDecimalDisplay(price.String, "price")
		if err != nil {
			return err
		}
		item.Price = display
		item.PriceDecimal = cloneDecimalString(price.String)
	}
	item.CumulativeQuoteQtyDecimal = ""
	if cumulativeQuote.Valid {
		if _, err := exactDecimalDisplay(cumulativeQuote.String, "cumulative_quote_qty"); err != nil {
			return err
		}
		item.CumulativeQuoteQtyDecimal = cumulativeQuote.String
	}
	return nil
}

func assignFillDecimals(item *OrderFill, qty, price, fee, quote string) error {
	values := []struct {
		raw   string
		field string
		set   func(string, float64)
	}{
		{qty, "fill_qty", func(raw string, display float64) { item.QtyDecimal, item.Qty = raw, display }},
		{price, "fill_price", func(raw string, display float64) { item.FillPriceDecimal, item.FillPrice = raw, display }},
		{fee, "fill_fee", func(raw string, display float64) { item.FeeDecimal, item.Fee = raw, display }},
		{quote, "quote_qty", func(raw string, display float64) { item.QuoteQtyDecimal, item.QuoteQty = raw, display }},
	}
	for _, value := range values {
		display, err := exactDecimalDisplay(value.raw, value.field)
		if err != nil {
			return err
		}
		value.set(value.raw, display)
	}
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
