package lifecycle

import (
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
)

var ErrPendingRecoverySignal = errors.New("pending forced-event recovery signal")

type FillDelta struct {
	ExchangeTradeID  string         `json:"exchange_trade_id,omitempty"`
	ExchangeOrderID  string         `json:"exchange_order_id,omitempty"`
	Symbol           string         `json:"symbol,omitempty"`
	QtyDecimal       string         `json:"qty_decimal,omitempty"`
	FillPriceDecimal string         `json:"fill_price_decimal,omitempty"`
	FeeDecimal       string         `json:"fee_decimal,omitempty"`
	QuoteQtyDecimal  string         `json:"quote_qty_decimal,omitempty"`
	FeeAsset         string         `json:"fee_asset,omitempty"`
	FeeMissing       bool           `json:"fee_missing,omitempty"`
	TradeTime        time.Time      `json:"trade_time,omitempty"`
	ExecutionMark    *ExecutionMark `json:"execution_mark,omitempty"`
}

type ExecutionMark struct {
	PriceDecimal string    `json:"price_decimal"`
	ObservedAt   time.Time `json:"observed_at"`
	ReceivedAt   time.Time `json:"received_at"`
	Source       string    `json:"source"`
}

func ValidateExecutionMark(mark ExecutionMark) error {
	price, ok := new(big.Rat).SetString(strings.TrimSpace(mark.PriceDecimal))
	if !ok || price.Sign() <= 0 {
		return fmt.Errorf("execution mark price must be a positive decimal")
	}
	if mark.ObservedAt.IsZero() || mark.ReceivedAt.IsZero() {
		return fmt.Errorf("execution mark timestamps are required")
	}
	if strings.TrimSpace(mark.Source) == "" {
		return fmt.Errorf("execution mark source is required")
	}
	return nil
}

type OrderState struct {
	ExchangeOrderID           string    `json:"exchange_order_id,omitempty"`
	ClientOrderID             string    `json:"client_order_id,omitempty"`
	Symbol                    string    `json:"symbol,omitempty"`
	Side                      string    `json:"side,omitempty"`
	Status                    string    `json:"status,omitempty"`
	OrigQtyDecimal            string    `json:"orig_qty_decimal,omitempty"`
	ExecutedQtyDecimal        string    `json:"executed_qty_decimal,omitempty"`
	RemainingQtyDecimal       string    `json:"remaining_qty_decimal,omitempty"`
	AvgPriceDecimal           string    `json:"avg_price_decimal,omitempty"`
	PriceDecimal              *string   `json:"price_decimal,omitempty"`
	CumulativeQuoteQtyDecimal string    `json:"cumulative_quote_qty_decimal,omitempty"`
	UpdatedAt                 time.Time `json:"updated_at,omitempty"`
}

type Event struct {
	EventID         int64
	SessionID       string
	PortfolioID     int64
	VenueID         int64
	Environment     int32
	Exchange        int32
	Market          int32
	PositionSide    portfoliov1.FuturesPositionSide
	Side            string
	IntentID        string
	AttemptID       string
	OrderID         string
	ExchangeOrderID string
	ExchangeTradeID string
	EventType       string
	EventSource     string
	OrderStatus     string
	FillDelta       FillDelta
	OrderState      OrderState
	OccurredAt      time.Time
	CreatedAt       time.Time
}

// RecoverySignal retains only trusted exchange classification until the
// matching authoritative fill has been persisted.
type RecoverySignal struct {
	OrderID           string
	VenueID           int64
	Exchange          int32
	Market            int32
	Symbol            string
	ExchangeOrderID   string
	ExchangeTradeID   string
	EventType         string
	ExchangeEventTime time.Time
}

func ValidateRecoverySignalMatch(signal RecoverySignal, order OpenOrder, fill FillDelta) error {
	if signal.EventType != "liquidation" || signal.ExchangeEventTime.IsZero() || signal.ExchangeEventTime.UnixMilli() <= 0 ||
		signal.OrderID != order.OrderID || signal.VenueID != order.VenueID ||
		signal.Exchange != order.Exchange || signal.Market != order.Market ||
		!strings.EqualFold(strings.TrimSpace(signal.Symbol), strings.TrimSpace(fill.Symbol)) ||
		signal.ExchangeOrderID != fill.ExchangeOrderID || signal.ExchangeTradeID != fill.ExchangeTradeID {
		return fmt.Errorf("recovery signal does not match authoritative fill route and identity")
	}
	return nil
}

// MatchPendingRecoverySignals requires every durable forced-event signal for
// an order to have a fully validated fill in the same recovery snapshot.
func MatchPendingRecoverySignals(signals []RecoverySignal, order OpenOrder, fills []FillDelta) (map[string]string, error) {
	fillsByTradeID := make(map[string]FillDelta, len(fills))
	for _, fill := range fills {
		tradeID := strings.TrimSpace(fill.ExchangeTradeID)
		if tradeID != "" {
			fillsByTradeID[tradeID] = fill
		}
	}
	eventTypes := make(map[string]string, len(signals))
	for _, signal := range signals {
		tradeID := strings.TrimSpace(signal.ExchangeTradeID)
		fill, ok := fillsByTradeID[tradeID]
		if !ok {
			return nil, fmt.Errorf("pending recovery signal has no matching authoritative fill")
		}
		if err := ValidateRecoverySignalMatch(signal, order, fill); err != nil {
			return nil, err
		}
		eventTypes[tradeID] = signal.EventType
	}
	return eventTypes, nil
}

const (
	EventSourcePlaceOrder   = "place_order"
	EventSourceWebsocket    = "websocket"
	EventSourceRESTRecovery = "rest_recovery"
	EventSourceForceClose   = "force_close"
)

func ValidateEventRouteFacts(event Event) error {
	if strings.TrimSpace(event.EventType) == "" {
		return fmt.Errorf("event_type is required")
	}
	if !isAllowedEventSource(event.EventSource) {
		return fmt.Errorf("unsupported event_source: %s", event.EventSource)
	}
	if event.PortfolioID <= 0 {
		return fmt.Errorf("portfolio_id is required")
	}
	if event.VenueID <= 0 {
		return fmt.Errorf("venue_id is required")
	}
	if event.Exchange <= 0 {
		return fmt.Errorf("exchange is required")
	}
	if event.Market <= 0 {
		return fmt.Errorf("market is required")
	}
	switch event.PositionSide {
	case portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH,
		portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_LONG,
		portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_SHORT:
	default:
		return fmt.Errorf("unsupported position_side: %d", event.PositionSide)
	}
	if strings.TrimSpace(event.Side) == "" {
		return fmt.Errorf("side is required")
	}
	if strings.TrimSpace(firstNonEmpty(event.FillDelta.Symbol, event.OrderState.Symbol)) == "" {
		return fmt.Errorf("symbol is required")
	}
	return nil
}

func isAllowedEventSource(source string) bool {
	switch strings.TrimSpace(source) {
	case EventSourcePlaceOrder, EventSourceWebsocket, EventSourceRESTRecovery, EventSourceForceClose:
		return true
	default:
		return false
	}
}

func EventIdentityKey(event Event) string {
	orderID := strings.TrimSpace(firstNonEmpty(
		event.ExchangeOrderID,
		event.FillDelta.ExchangeOrderID,
		event.OrderState.ExchangeOrderID,
	))
	tradeID := strings.TrimSpace(firstNonEmpty(event.ExchangeTradeID, event.FillDelta.ExchangeTradeID))
	if orderID == "" {
		return ""
	}
	if tradeID != "" {
		return strings.Join([]string{
			"trade",
			strings.ToUpper(orderID),
			strings.ToUpper(tradeID),
		}, "|")
	}

	status := strings.TrimSpace(firstNonEmpty(event.OrderStatus, event.OrderState.Status))
	identityTime := event.OrderState.UpdatedAt
	if identityTime.IsZero() {
		identityTime = event.OccurredAt
	}
	if status == "" || identityTime.IsZero() {
		return ""
	}
	return strings.Join([]string{
		"state",
		strings.ToUpper(orderID),
		strings.ToUpper(status),
		event.OrderState.ExecutedQtyDecimal,
		identityTime.UTC().Format(time.RFC3339Nano),
	}, "|")
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
