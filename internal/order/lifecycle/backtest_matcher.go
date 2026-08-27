package lifecycle

import (
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
)

type BacktestBar struct {
	Symbol string
	Time   time.Time
	Open   float64
	High   float64
	Low    float64
	Close  float64
}

type BacktestLimitOrder struct {
	SessionID       string
	PortfolioID     int64
	VenueID         int64
	Environment     int32
	Exchange        int32
	Market          int32
	PositionSide    portfoliov1.FuturesPositionSide
	IntentID        string
	AttemptID       string
	OrderID         string
	ExchangeOrderID string
	ClientOrderID   string
	Symbol          string
	Side            string
	Qty             float64
	LimitPrice      float64
	FeeRate         float64
}

type BacktestMatchResult struct {
	State  OrderState
	Event  *Event
	Filled bool
}

func MatchBacktestLimitGTC(order BacktestLimitOrder, bar BacktestBar) BacktestMatchResult {
	state := OrderState{
		ExchangeOrderID:     order.ExchangeOrderID,
		ClientOrderID:       order.ClientOrderID,
		Symbol:              firstNonEmpty(order.Symbol, bar.Symbol),
		Status:              "NEW",
		OrigQtyDecimal:      calculatedDecimal(math.Abs(order.Qty)),
		ExecutedQtyDecimal:  "0",
		RemainingQtyDecimal: calculatedDecimal(math.Abs(order.Qty)),
		AvgPriceDecimal:     "0",
		UpdatedAt:           bar.Time,
	}
	if order.LimitPrice <= 0 || order.Qty == 0 || !limitTouched(order.Side, order.LimitPrice, bar) {
		return BacktestMatchResult{State: state}
	}

	qty := math.Abs(order.Qty)
	fee := qty * order.LimitPrice * order.FeeRate
	fill := FillDelta{
		ExchangeOrderID:  order.ExchangeOrderID,
		Symbol:           state.Symbol,
		QtyDecimal:       calculatedDecimal(qty),
		FillPriceDecimal: calculatedDecimal(order.LimitPrice),
		FeeDecimal:       calculatedDecimal(fee),
		QuoteQtyDecimal:  calculatedDecimal(qty * order.LimitPrice),
		TradeTime:        bar.Time,
	}
	state.Status = "FILLED"
	state.ExecutedQtyDecimal = calculatedDecimal(qty)
	state.RemainingQtyDecimal = "0"
	state.AvgPriceDecimal = calculatedDecimal(order.LimitPrice)
	state.CumulativeQuoteQtyDecimal = calculatedDecimal(qty * order.LimitPrice)
	return BacktestMatchResult{
		State: state,
		Event: &Event{
			SessionID:       order.SessionID,
			PortfolioID:     order.PortfolioID,
			VenueID:         order.VenueID,
			Environment:     order.Environment,
			Exchange:        order.Exchange,
			Market:          order.Market,
			PositionSide:    order.PositionSide,
			Side:            order.Side,
			IntentID:        order.IntentID,
			AttemptID:       order.AttemptID,
			OrderID:         order.OrderID,
			ExchangeOrderID: order.ExchangeOrderID,
			EventType:       "fill",
			OrderStatus:     state.Status,
			FillDelta:       fill,
			OrderState:      state,
			OccurredAt:      bar.Time,
		},
		Filled: true,
	}
}

func CancelBacktestLimitOrder(order BacktestLimitOrder, at time.Time) Event {
	state := OrderState{
		ExchangeOrderID:     order.ExchangeOrderID,
		ClientOrderID:       order.ClientOrderID,
		Symbol:              order.Symbol,
		Status:              "CANCELED",
		OrigQtyDecimal:      calculatedDecimal(math.Abs(order.Qty)),
		ExecutedQtyDecimal:  "0",
		RemainingQtyDecimal: calculatedDecimal(math.Abs(order.Qty)),
		AvgPriceDecimal:     "0",
		UpdatedAt:           at,
	}
	return Event{
		SessionID:       order.SessionID,
		PortfolioID:     order.PortfolioID,
		VenueID:         order.VenueID,
		Environment:     order.Environment,
		Exchange:        order.Exchange,
		Market:          order.Market,
		PositionSide:    order.PositionSide,
		Side:            order.Side,
		IntentID:        order.IntentID,
		AttemptID:       order.AttemptID,
		OrderID:         order.OrderID,
		ExchangeOrderID: order.ExchangeOrderID,
		EventType:       "canceled",
		OrderStatus:     "CANCELED",
		OrderState:      state,
		OccurredAt:      at,
	}
}

func calculatedDecimal(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}

func limitTouched(side string, price float64, bar BacktestBar) bool {
	switch strings.ToUpper(strings.TrimSpace(side)) {
	case "BUY":
		return bar.Low <= price
	case "SELL":
		return bar.High >= price
	default:
		return false
	}
}
