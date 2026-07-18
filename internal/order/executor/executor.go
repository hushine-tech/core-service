package executor

import (
	"context"
	"errors"
	"time"

	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

// OrderRequest is the normalised order payload passed to all executors.
type OrderRequest struct {
	PortfolioID      int64
	Exchange         int32
	Market           int32
	Symbol           string
	Side             string // "BUY" / "SELL"
	PositionSide     int32  // 0=BOTH/none, 1=LONG, 2=SHORT
	OrderType        string // "MARKET" / "LIMIT"
	TimeInForce      string // LIMIT default is GTC
	PostOnly         bool
	GoodTillDate     *time.Time
	ReduceOnly       bool
	Qty              float64
	QtyDecimal       string
	Price            *float64 // nil = market order
	PriceDecimal     *string
	MarkPrice        float64 // current mark price (used by mock executor)
	MarkPriceDecimal string
	ClientOrderID    string
}

type RecoveryRequest struct {
	PortfolioID     int64
	Symbol          string
	ClientOrderID   string
	ExchangeOrderID string
}

type FillResult struct {
	ExchangeTradeID  string
	Qty              float64
	QtyDecimal       string
	FillPrice        float64
	FillPriceDecimal string
	Fee              float64
	FeeDecimal       string
	QuoteQty         float64
	QuoteQtyDecimal  string
	FeeAsset         string
	FeeMissing       bool
}

// OrderResult captures the exchange execution outcome for one attempt.
type OrderResult struct {
	ExchangeOrderID           string
	ClientOrderID             string
	Symbol                    string
	Side                      string
	OrderType                 string
	TimeInForce               string
	Status                    string // "NEW" / "PARTIALLY_FILLED" / "FILLED" / "FAILED" / ...
	OrigQty                   float64
	OrigQtyDecimal            string
	ExecutedQty               float64
	ExecutedQtyDecimal        string
	RemainingQty              float64
	RemainingQtyDecimal       string
	AvgPrice                  float64
	AvgPriceDecimal           string
	Price                     float64
	PriceDecimal              *string
	CumulativeQuoteQtyDecimal string
	Fills                     []FillResult
	ErrorMessage              string
	FillPending               bool
}

var ErrOrderNotFound = errors.New("exchange order not found")

// Executor routes an order to the appropriate execution backend.
type Executor interface {
	Execute(ctx context.Context, req OrderRequest, meta portfoliometa.Meta) (OrderResult, error)
	Resolve(ctx context.Context, req RecoveryRequest, meta portfoliometa.Meta) (OrderResult, error)
}
