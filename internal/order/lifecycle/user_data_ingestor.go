package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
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

	avgPriceDecimal, avgPrice := exactUserDataAverage(
		event.CumulativeQuoteQtyDecimal,
		event.AccumulatedFilledQtyDecimal,
		event.LastFilledPriceDecimal,
		event.LastFilledPrice,
	)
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
			OrigQty:                   event.OrigQty,
			OrigQtyDecimal:            event.OrigQtyDecimal,
			ExecutedQty:               event.AccumulatedFilledQty,
			ExecutedQtyDecimal:        event.AccumulatedFilledQtyDecimal,
			RemainingQty:              event.RemainingQty,
			RemainingQtyDecimal:       event.RemainingQtyDecimal,
			AvgPrice:                  avgPrice,
			AvgPriceDecimal:           avgPriceDecimal,
			CumulativeQuoteQtyDecimal: event.CumulativeQuoteQtyDecimal,
			UpdatedAt:                 occurredAt,
		},
		OccurredAt: occurredAt,
	}
	hasFillQty, err := positiveExactUserDataDecimal(event.LastFilledQtyDecimal, event.LastFilledQty)
	if err != nil {
		return Event{}, fmt.Errorf("invalid user-data last filled quantity: %w", err)
	}
	if (execType == "TRADE" || event.Liquidation) && hasFillQty {
		if event.Liquidation {
			lifecycleEvent.EventType = "liquidation"
		} else {
			lifecycleEvent.EventType = "fill"
		}
		lifecycleEvent.FillDelta = FillDelta{
			ExchangeTradeID:  event.ExchangeTradeID,
			ExchangeOrderID:  firstNonEmpty(event.ExchangeOrderID, order.ExchangeOrderID),
			Symbol:           firstNonEmpty(event.Symbol, order.Symbol),
			Qty:              event.LastFilledQty,
			QtyDecimal:       event.LastFilledQtyDecimal,
			FillPrice:        event.LastFilledPrice,
			FillPriceDecimal: event.LastFilledPriceDecimal,
			Fee:              event.Fee,
			FeeDecimal:       event.FeeDecimal,
			QuoteQty:         event.LastQuoteQty,
			QuoteQtyDecimal:  event.LastQuoteQtyDecimal,
			FeeAsset:         event.FeeAsset,
			TradeTime:        occurredAt,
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

func positiveExactUserDataDecimal(exact string, display float64) (bool, error) {
	exact = strings.TrimSpace(exact)
	if exact == "" {
		if display < 0 {
			return false, fmt.Errorf("negative display quantity")
		}
		return display > 0, nil
	}
	value, ok := new(big.Rat).SetString(exact)
	if !ok || value.Sign() < 0 {
		return false, fmt.Errorf("invalid exact quantity %q", exact)
	}
	return value.Sign() > 0, nil
}

func exactUserDataAverage(cumulativeQuote, executedQty, fallbackExact string, fallbackDisplay float64) (string, float64) {
	quote, quoteOK := new(big.Rat).SetString(cumulativeQuote)
	executed, executedOK := new(big.Rat).SetString(executedQty)
	if quoteOK && executedOK && quote.Sign() > 0 && executed.Sign() > 0 {
		average := new(big.Rat).Quo(quote, executed)
		raw := strings.TrimRight(strings.TrimRight(average.FloatString(18), "0"), ".")
		if display, err := strconv.ParseFloat(raw, 64); err == nil {
			return raw, display
		}
	}
	if fallbackExact != "" {
		if display, err := strconv.ParseFloat(fallbackExact, 64); err == nil {
			return fallbackExact, display
		}
	}
	return "", fallbackDisplay
}

func isTerminalUserDataStatus(status string) bool {
	switch status {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED":
		return true
	default:
		return false
	}
}
