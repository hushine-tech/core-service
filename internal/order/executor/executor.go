package executor

import (
	"context"
	"errors"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

// OrderRequest is the normalised order payload passed to all executors.
type OrderRequest struct {
	PortfolioID      int64
	Exchange         int32
	Market           int32
	Symbol           string
	Side             string // "BUY" / "SELL"
	PositionSide     portfoliov1.FuturesPositionSide
	OrderType        string // "MARKET" / "LIMIT"
	TimeInForce      string // LIMIT default is GTC
	PostOnly         bool
	GoodTillDate     *time.Time
	ReduceOnly       bool
	QtyDecimal       string
	PriceDecimal     *string // nil = market order
	MarkPriceDecimal string
	ClientOrderID    string
}

type RecoveryRequest struct {
	PortfolioID     int64
	Symbol          string
	Side            string
	OrigQtyDecimal  string
	ClientOrderID   string
	ExchangeOrderID string
}

type FillResult struct {
	ExchangeTradeID  string
	ExchangeOrderID  string
	Symbol           string
	QtyDecimal       string
	FillPriceDecimal string
	FeeDecimal       string
	QuoteQtyDecimal  string
	FeeAsset         string
	FeeMissing       bool
	TradeTime        time.Time
	ExecutionMark    *lifecycle.ExecutionMark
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
	OrigQtyDecimal            string
	ExecutedQtyDecimal        string
	RemainingQtyDecimal       string
	AvgPriceDecimal           string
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
