package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

var ErrOpenOrderNotFound = errors.New("open order not found")

type UserDataOrderResolver interface {
	ResolveOpenOrderByExchangeRef(ctx context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (OpenOrder, error)
}

type UserDataIngestStore interface {
	EventStore
	UserDataOrderResolver
}

type UserDataIngestor struct {
	store UserDataIngestStore
}

func NewUserDataIngestor(store UserDataIngestStore) *UserDataIngestor {
	return &UserDataIngestor{store: store}
}

func (i *UserDataIngestor) Ingest(ctx context.Context, venueID int64, exchange, market int32, event adapter.UserDataOrderEvent) error {
	_, err := i.IngestWithResult(ctx, venueID, exchange, market, event)
	return err
}

// IngestWithResult persists one route-qualified lifecycle event and returns
// the resolved order/session facts. Stream orchestration uses those facts to
// trigger the authoritative Spot wallet repair after fills and terminal state
// changes without guessing a Session from another order on the same route.
func (i *UserDataIngestor) IngestWithResult(ctx context.Context, venueID int64, exchange, market int32, event adapter.UserDataOrderEvent) (Event, error) {
	execType := strings.ToUpper(strings.TrimSpace(event.ExecutionType))
	status := strings.ToUpper(strings.TrimSpace(event.OrderStatus))
	if !event.Liquidation && execType != "TRADE" && status == "" {
		return Event{}, nil
	}
	if err := validateUserDataDecimals(event); err != nil {
		return Event{}, err
	}
	order, err := i.store.ResolveOpenOrderByExchangeRef(
		ctx,
		venueID,
		exchange,
		market,
		strings.ToUpper(strings.TrimSpace(event.Symbol)),
		event.ExchangeOrderID,
		event.ClientOrderID,
	)
	if err != nil {
		return Event{}, err
	}
	occurredAt := event.EventTime
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}

	avgPriceDecimal, err := exactUserDataAverage(
		event.CumulativeQuoteQtyDecimal,
		event.AccumulatedFilledQtyDecimal,
		event.LastFilledPriceDecimal,
	)
	if err != nil {
		return Event{}, fmt.Errorf("invalid user-data average price: %w", err)
	}
	lifecycleEvent := Event{
		SessionID:       order.SessionID,
		PortfolioID:     order.PortfolioID,
		VenueID:         order.VenueID,
		Environment:     order.Environment,
		Exchange:        order.Exchange,
		Market:          order.Market,
		PositionSide:    order.PositionSide,
		Side:            firstNonEmpty(event.Side, order.Side),
		IntentID:        order.IntentID,
		AttemptID:       order.AttemptID,
		OrderID:         order.OrderID,
		ExchangeOrderID: firstNonEmpty(event.ExchangeOrderID, order.ExchangeOrderID),
		ExchangeTradeID: event.ExchangeTradeID,
		EventSource:     EventSourceWebsocket,
		OrderStatus:     status,
		OrderState: OrderState{
			ExchangeOrderID:           firstNonEmpty(event.ExchangeOrderID, order.ExchangeOrderID),
			ClientOrderID:             firstNonEmpty(event.ClientOrderID, order.ClientOrderID),
			Symbol:                    firstNonEmpty(event.Symbol, order.Symbol),
			Status:                    status,
			OrigQtyDecimal:            event.OrigQtyDecimal,
			ExecutedQtyDecimal:        event.AccumulatedFilledQtyDecimal,
			RemainingQtyDecimal:       event.RemainingQtyDecimal,
			AvgPriceDecimal:           avgPriceDecimal,
			CumulativeQuoteQtyDecimal: event.CumulativeQuoteQtyDecimal,
			UpdatedAt:                 occurredAt,
		},
		OccurredAt: occurredAt,
	}
	hasFillQty, err := positiveExactUserDataDecimal(event.LastFilledQtyDecimal)
	if err != nil {
		return Event{}, fmt.Errorf("invalid user-data last filled quantity: %w", err)
	}
	if (execType == "TRADE" || event.Liquidation) && hasFillQty {
		tradeTime := event.TradeTime
		if tradeTime.IsZero() {
			tradeTime = occurredAt
		}
		if event.Liquidation {
			lifecycleEvent.EventType = "liquidation"
		} else {
			lifecycleEvent.EventType = "fill"
		}
		lifecycleEvent.FillDelta = FillDelta{
			ExchangeTradeID:  event.ExchangeTradeID,
			ExchangeOrderID:  firstNonEmpty(event.ExchangeOrderID, order.ExchangeOrderID),
			Symbol:           firstNonEmpty(event.Symbol, order.Symbol),
			QtyDecimal:       event.LastFilledQtyDecimal,
			FillPriceDecimal: event.LastFilledPriceDecimal,
			FeeDecimal:       event.FeeDecimal,
			QuoteQtyDecimal:  event.LastQuoteQtyDecimal,
			FeeAsset:         event.FeeAsset,
			TradeTime:        tradeTime,
			ExecutionMark:    executionMarkFromUserData(event.ExecutionMark),
		}
	} else if event.Liquidation {
		lifecycleEvent.EventType = "liquidation"
	} else if isTerminalUserDataStatus(status) {
		lifecycleEvent.EventType = "terminal"
	} else {
		lifecycleEvent.EventType = "state"
	}
	if err := ValidateEventRouteFacts(lifecycleEvent); err != nil {
		return Event{}, err
	}
	return i.store.SaveLifecycleEvent(ctx, lifecycleEvent)
}

func executionMarkFromUserData(mark *adapter.ExecutionMark) *ExecutionMark {
	if mark == nil {
		return nil
	}
	return &ExecutionMark{PriceDecimal: mark.PriceDecimal, ObservedAt: mark.ObservedAt, ReceivedAt: mark.ReceivedAt, Source: mark.Source}
}

func positiveExactUserDataDecimal(exact string) (bool, error) {
	value, ok := new(big.Rat).SetString(exact)
	if !ok || value.Sign() < 0 {
		return false, fmt.Errorf("invalid exact quantity %q", exact)
	}
	return value.Sign() > 0, nil
}

func exactUserDataAverage(cumulativeQuote, executedQty, fallbackExact string) (string, error) {
	quote, quoteOK := new(big.Rat).SetString(cumulativeQuote)
	executed, executedOK := new(big.Rat).SetString(executedQty)
	if quoteOK && executedOK && quote.Sign() > 0 && executed.Sign() > 0 {
		average := new(big.Rat).Quo(quote, executed)
		raw := strings.TrimRight(strings.TrimRight(average.FloatString(18), "0"), ".")
		if _, err := parseLifecycleUnsignedDecimal(raw); err != nil {
			return "", err
		}
		return raw, nil
	}
	if _, err := parseLifecycleUnsignedDecimal(fallbackExact); err != nil {
		return "", err
	}
	return fallbackExact, nil
}

func validateUserDataDecimals(event adapter.UserDataOrderEvent) error {
	for _, value := range []struct {
		name string
		raw  string
	}{
		{"last filled quantity", event.LastFilledQtyDecimal},
		{"last filled price", event.LastFilledPriceDecimal},
		{"last quote quantity", event.LastQuoteQtyDecimal},
		{"accumulated filled quantity", event.AccumulatedFilledQtyDecimal},
		{"cumulative quote quantity", event.CumulativeQuoteQtyDecimal},
		{"original quantity", event.OrigQtyDecimal},
		{"remaining quantity", event.RemainingQtyDecimal},
		{"fee", event.FeeDecimal},
	} {
		if _, err := parseLifecycleUnsignedDecimal(value.raw); err != nil {
			return fmt.Errorf("invalid user-data %s: %w", value.name, err)
		}
	}
	return nil
}

func parseLifecycleUnsignedDecimal(raw string) (*big.Rat, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return nil, fmt.Errorf("decimal must be an unsigned plain value")
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 || parts[0] == "" || len(parts) == 2 && parts[1] == "" {
		return nil, fmt.Errorf("decimal must be an unsigned plain value")
	}
	for _, part := range parts {
		for _, char := range part {
			if char < '0' || char > '9' {
				return nil, fmt.Errorf("decimal must be an unsigned plain value")
			}
		}
	}
	integer := strings.TrimLeft(parts[0], "0")
	if integer == "" {
		integer = "0"
	}
	if len(integer) > 20 || len(parts) == 2 && len(parts[1]) > 18 {
		return nil, fmt.Errorf("decimal is outside the supported numeric(38,18) range")
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok || value.Sign() < 0 {
		return nil, fmt.Errorf("decimal must be an unsigned plain value")
	}
	return value, nil
}

func isTerminalUserDataStatus(status string) bool {
	switch status {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED":
		return true
	default:
		return false
	}
}
