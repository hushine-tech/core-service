package executor

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

// MockExecutor simulates order fills for the backtest environment.
// It applies a fixed slippage (in basis points) against the mark price or specified limit price.
type MockExecutor struct{}

func NewMockExecutor() *MockExecutor { return &MockExecutor{} }

func (e *MockExecutor) Execute(_ context.Context, req OrderRequest, meta portfoliometa.Meta) (OrderResult, error) {
	orderType := strings.ToUpper(strings.TrimSpace(firstNonEmpty(req.OrderType, "MARKET")))
	if orderType == "LIMIT" {
		return e.executeLimit(req, meta), nil
	}

	qty, qtyErr := mockDecimalFloat(req.QtyDecimal, "quantity")
	markPrice, markErr := mockDecimalFloat(req.MarkPriceDecimal, "mark price")
	if qtyErr != nil || markErr != nil {
		return failed(req, firstNonEmpty(errorText(qtyErr), errorText(markErr))), nil
	}
	basePrice := markPrice
	if req.PriceDecimal != nil {
		price, err := mockDecimalFloat(*req.PriceDecimal, "price")
		if err != nil {
			return failed(req, err.Error()), nil
		}
		basePrice = price
	}

	// Apply slippage: BUY pays more, SELL receives less.
	slippageFactor := meta.SlippageBps / 10000.0
	side, ok := normalizeMockOrderSide(req.Side)
	if !ok {
		return OrderResult{
			ClientOrderID: req.ClientOrderID,
			Symbol:        req.Symbol,
			Side:          req.Side,
			OrderType:     orderType,
			TimeInForce:   req.TimeInForce,
			Status:        "FAILED",
			ErrorMessage:  "unsupported order side: " + req.Side,
		}, nil
	}
	var fillPrice float64
	if side == "BUY" {
		fillPrice = basePrice * (1 + slippageFactor)
	} else {
		fillPrice = basePrice * (1 - slippageFactor)
	}
	fillPrice = math.Round(fillPrice*1e8) / 1e8 // avoid floating-point drift

	fee := math.Abs(qty) * fillPrice * meta.DefaultFeeRate
	fillPriceDecimal := mockCalculatedDecimal(fillPrice)
	feeDecimal := mockCalculatedDecimal(fee)
	quoteQtyDecimal := mockCalculatedDecimal(math.Abs(qty) * fillPrice)

	return OrderResult{
		ExchangeOrderID:           uuid.New().String(),
		ClientOrderID:             req.ClientOrderID,
		Symbol:                    req.Symbol,
		Side:                      side,
		OrderType:                 orderType,
		TimeInForce:               req.TimeInForce,
		Status:                    "FILLED",
		OrigQtyDecimal:            req.QtyDecimal,
		ExecutedQtyDecimal:        req.QtyDecimal,
		RemainingQtyDecimal:       "0",
		AvgPriceDecimal:           fillPriceDecimal,
		PriceDecimal:              cloneStringPointer(req.PriceDecimal),
		CumulativeQuoteQtyDecimal: quoteQtyDecimal,
		Fills: []FillResult{{
			QtyDecimal:       req.QtyDecimal,
			FillPriceDecimal: fillPriceDecimal,
			FeeDecimal:       feeDecimal,
			QuoteQtyDecimal:  quoteQtyDecimal,
		}},
	}, nil
}

func (e *MockExecutor) executeLimit(req OrderRequest, meta portfoliometa.Meta) OrderResult {
	exchangeOrderID := uuid.New().String()
	side, ok := normalizeMockOrderSide(req.Side)
	if !ok {
		return OrderResult{
			ExchangeOrderID: exchangeOrderID,
			ClientOrderID:   req.ClientOrderID,
			Symbol:          req.Symbol,
			Side:            req.Side,
			OrderType:       "LIMIT",
			TimeInForce:     firstNonEmpty(req.TimeInForce, "GTC"),
			Status:          "FAILED",
			ErrorMessage:    "unsupported order side: " + req.Side,
		}
	}
	req.Side = side
	qty, qtyErr := mockDecimalFloat(req.QtyDecimal, "quantity")
	markPrice, markErr := mockDecimalFloat(req.MarkPriceDecimal, "mark price")
	limitPrice := 0.0
	var priceErr error
	if req.PriceDecimal != nil {
		limitPrice, priceErr = mockDecimalFloat(*req.PriceDecimal, "price")
	}
	if qtyErr != nil || markErr != nil || priceErr != nil || markPrice <= 0 || limitPrice <= 0 {
		return openLimitResult(req, exchangeOrderID)
	}
	now := time.Now().UTC()
	result := lifecycle.MatchBacktestLimitGTC(lifecycle.BacktestLimitOrder{
		PortfolioID:     req.PortfolioID,
		VenueID:         meta.VenueID,
		ExchangeOrderID: exchangeOrderID,
		ClientOrderID:   req.ClientOrderID,
		Symbol:          req.Symbol,
		Side:            side,
		Qty:             qty,
		LimitPrice:      limitPrice,
		FeeRate:         meta.DefaultFeeRate,
	}, lifecycle.BacktestBar{
		Symbol: req.Symbol,
		Time:   now,
		Open:   markPrice,
		High:   markPrice,
		Low:    markPrice,
		Close:  markPrice,
	})

	out := OrderResult{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             req.ClientOrderID,
		Symbol:                    req.Symbol,
		Side:                      side,
		OrderType:                 "LIMIT",
		TimeInForce:               firstNonEmpty(req.TimeInForce, "GTC"),
		Status:                    result.State.Status,
		OrigQtyDecimal:            result.State.OrigQtyDecimal,
		ExecutedQtyDecimal:        result.State.ExecutedQtyDecimal,
		RemainingQtyDecimal:       result.State.RemainingQtyDecimal,
		AvgPriceDecimal:           result.State.AvgPriceDecimal,
		PriceDecimal:              cloneStringPointer(req.PriceDecimal),
		CumulativeQuoteQtyDecimal: result.State.CumulativeQuoteQtyDecimal,
	}
	if result.Event != nil {
		out.Fills = []FillResult{{
			QtyDecimal:       result.Event.FillDelta.QtyDecimal,
			FillPriceDecimal: result.Event.FillDelta.FillPriceDecimal,
			FeeDecimal:       result.Event.FillDelta.FeeDecimal,
			QuoteQtyDecimal:  result.Event.FillDelta.QuoteQtyDecimal,
		}}
	}
	return out
}

func openLimitResult(req OrderRequest, exchangeOrderID string) OrderResult {
	return OrderResult{
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             req.ClientOrderID,
		Symbol:                    req.Symbol,
		Side:                      req.Side,
		OrderType:                 "LIMIT",
		TimeInForce:               firstNonEmpty(req.TimeInForce, "GTC"),
		Status:                    "NEW",
		OrigQtyDecimal:            req.QtyDecimal,
		ExecutedQtyDecimal:        "0",
		RemainingQtyDecimal:       req.QtyDecimal,
		AvgPriceDecimal:           "0",
		PriceDecimal:              cloneStringPointer(req.PriceDecimal),
		CumulativeQuoteQtyDecimal: "0",
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func normalizeMockOrderSide(side string) (string, bool) {
	normalized := strings.ToUpper(strings.TrimSpace(side))
	switch normalized {
	case "BUY", "SELL":
		return normalized, true
	default:
		return "", false
	}
}

func mockDecimalFloat(raw, field string) (float64, error) {
	if _, err := executorCanonicalDecimal(raw, field); err != nil {
		return 0, err
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", field, raw, err)
	}
	return value, nil
}

func mockCalculatedDecimal(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (e *MockExecutor) Resolve(_ context.Context, _ RecoveryRequest, _ portfoliometa.Meta) (OrderResult, error) {
	return OrderResult{}, ErrOrderNotFound
}
