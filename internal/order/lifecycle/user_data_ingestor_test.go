package lifecycle

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type userDataStore struct {
	open  OpenOrder
	saved []Event
}

type routeUserDataStore struct {
	opens []OpenOrder
	saved []Event
}

func (s *routeUserDataStore) ResolveOpenOrderByExchangeRef(_ context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (OpenOrder, error) {
	for _, order := range s.opens {
		if order.VenueID == venueID && order.Exchange == exchange && order.Market == market && order.Symbol == symbol &&
			(order.ExchangeOrderID == exchangeOrderID || order.ClientOrderID == clientOrderID) {
			return order, nil
		}
	}
	return OpenOrder{}, ErrOpenOrderNotFound
}

func (s *routeUserDataStore) SaveLifecycleEvent(_ context.Context, event Event) (Event, error) {
	s.saved = append(s.saved, event)
	return event, nil
}

func (s *userDataStore) ResolveOpenOrderByExchangeRef(_ context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (OpenOrder, error) {
	if s.open.VenueID == venueID && s.open.Exchange == exchange && s.open.Market == market && s.open.Symbol == symbol &&
		(s.open.ExchangeOrderID == exchangeOrderID || s.open.ClientOrderID == clientOrderID) {
		return s.open, nil
	}
	return OpenOrder{}, ErrOpenOrderNotFound
}

func (s *userDataStore) SaveLifecycleEvent(_ context.Context, event Event) (Event, error) {
	event.EventID = int64(len(s.saved) + 1)
	s.saved = append(s.saved, event)
	return event, nil
}

func TestUserDataIngestorWritesPartialFillEvent(t *testing.T) {
	store := &userDataStore{open: OpenOrder{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         2,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    1,
		Side:            "BUY",
		IntentID:        "intent-1",
		AttemptID:       "attempt-1",
		OrderID:         "order-1",
		ExchangeOrderID: "1001",
		ClientOrderID:   "cid-1",
		Symbol:          "ETHUSDT",
	}}
	ingestor := NewUserDataIngestor(store)
	markObserved := time.UnixMilli(1699999999000).UTC()
	err := ingestor.Ingest(context.Background(), 2, 1, 2, adapter.UserDataOrderEvent{
		EventSource:                 "websocket",
		EventTime:                   time.UnixMilli(1700000000000).UTC(),
		Symbol:                      "ETHUSDT",
		ClientOrderID:               "cid-1",
		ExchangeOrderID:             "1001",
		ExchangeTradeID:             "9001",
		Side:                        "BUY",
		PositionSide:                "LONG",
		OrderStatus:                 "PARTIALLY_FILLED",
		ExecutionType:               "TRADE",
		LastFilledQtyDecimal:        "0.2",
		LastFilledPriceDecimal:      "2000",
		LastQuoteQtyDecimal:         "400",
		AccumulatedFilledQtyDecimal: "0.2",
		CumulativeQuoteQtyDecimal:   "400",
		OrigQtyDecimal:              "1",
		RemainingQtyDecimal:         "0.8",
		FeeDecimal:                  "0.08",
		FeeAsset:                    "USDT",
		ExecutionMark:               &adapter.ExecutionMark{PriceDecimal: "1999.5", ObservedAt: markObserved, ReceivedAt: markObserved.Add(time.Millisecond), Source: "binance_mark_price_stream_1s"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.saved) != 1 {
		t.Fatalf("saved events = %d, want 1", len(store.saved))
	}
	got := store.saved[0]
	if got.EventType != "fill" || got.EventSource != EventSourceWebsocket || got.FillDelta.ExchangeTradeID != "9001" {
		t.Fatalf("unexpected event: %+v", got)
	}
	if got.FillDelta.QtyDecimal != "0.2" || got.FillDelta.FillPriceDecimal != "2000" || got.FillDelta.FeeDecimal != "0.08" {
		t.Fatalf("unexpected fill delta: %+v", got.FillDelta)
	}
	if got.FillDelta.ExecutionMark == nil || got.FillDelta.ExecutionMark.PriceDecimal != "1999.5" {
		t.Fatalf("execution mark = %+v, want preserved sampled fact", got.FillDelta.ExecutionMark)
	}
	if got.OrderState.Status != "PARTIALLY_FILLED" || got.OrderState.ExecutedQtyDecimal != "0.2" {
		t.Fatalf("unexpected order state: %+v", got.OrderState)
	}
}

func TestUserDataIngestorWritesLiquidationEvent(t *testing.T) {
	store := &userDataStore{open: OpenOrder{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         2,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "SELL",
		IntentID:        "intent-1",
		AttemptID:       "attempt-1",
		OrderID:         "order-1",
		ExchangeOrderID: "1001",
		ClientOrderID:   "cid-1",
		Symbol:          "ETHUSDT",
	}}
	ingestor := NewUserDataIngestor(store)
	err := ingestor.Ingest(context.Background(), 2, 1, 2, adapter.UserDataOrderEvent{
		EventSource:                 "websocket",
		EventTime:                   time.UnixMilli(1700000000000).UTC(),
		Symbol:                      "ETHUSDT",
		ClientOrderID:               "autoclose-1700000000",
		ExchangeOrderID:             "1001",
		ExchangeTradeID:             "9001",
		Side:                        "SELL",
		PositionSide:                "BOTH",
		OrderStatus:                 "FILLED",
		ExecutionType:               "CALCULATED",
		LastFilledQtyDecimal:        "0.2",
		LastFilledPriceDecimal:      "2000",
		LastQuoteQtyDecimal:         "400",
		AccumulatedFilledQtyDecimal: "0.2",
		CumulativeQuoteQtyDecimal:   "400",
		OrigQtyDecimal:              "0.2",
		RemainingQtyDecimal:         "0",
		FeeDecimal:                  "0.08",
		FeeAsset:                    "USDT",
		Liquidation:                 true,
		LiquidationReason:           "AUTO_CLOSE",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.saved) != 1 {
		t.Fatalf("saved events = %d, want 1", len(store.saved))
	}
	got := store.saved[0]
	if got.EventType != "liquidation" || got.EventSource != EventSourceWebsocket {
		t.Fatalf("unexpected event: %+v", got)
	}
	if got.FillDelta.ExchangeTradeID != "9001" || got.FillDelta.QtyDecimal != "0.2" || got.FillDelta.FillPriceDecimal != "2000" {
		t.Fatalf("unexpected fill delta: %+v", got.FillDelta)
	}
}

func TestUserDataIngestorPersistsNonTradeNewState(t *testing.T) {
	store := &userDataStore{open: OpenOrder{
		SessionID: "sess-new", PortfolioID: 1, VenueID: 2, Environment: 2, Exchange: 1, Market: 1,
		Side: "BUY", IntentID: "intent-new", AttemptID: "attempt-new", OrderID: "order-new",
		ExchangeOrderID: "1001", ClientOrderID: "cid-1", Symbol: "ETHUSDT",
	}}
	ingestor := NewUserDataIngestor(store)
	err := ingestor.Ingest(context.Background(), 2, 1, 1, adapter.UserDataOrderEvent{
		EventSource:          "websocket",
		EventTime:            time.Now().UTC(),
		ExchangeOrderID:      "1001",
		ClientOrderID:        "cid-1",
		OrderStatus:          "NEW",
		ExecutionType:        "NEW",
		Symbol:               "ETHUSDT",
		Side:                 "BUY",
		LastFilledQtyDecimal: "0", LastFilledPriceDecimal: "0", LastQuoteQtyDecimal: "0",
		AccumulatedFilledQtyDecimal: "0", CumulativeQuoteQtyDecimal: "0",
		OrigQtyDecimal: "1", RemainingQtyDecimal: "1", FeeDecimal: "0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.saved) != 1 || store.saved[0].EventType != "state" || store.saved[0].ExchangeTradeID != "" {
		t.Fatalf("saved events = %#v, want one state-only event", store.saved)
	}
}

func TestUserDataIngestorPreservesSpotExactLifecycleFacts(t *testing.T) {
	store := &userDataStore{open: OpenOrder{
		SessionID: "sess-exact", PortfolioID: 1, VenueID: 2, Environment: 2, Exchange: 1, Market: 1,
		Side: "BUY", IntentID: "intent-exact", AttemptID: "attempt-exact", OrderID: "order-exact",
		ExchangeOrderID: "1002", ClientOrderID: "cid-exact", Symbol: "ETHUSDT",
	}}
	ingestor := NewUserDataIngestor(store)
	err := ingestor.Ingest(context.Background(), 2, 1, 1, adapter.UserDataOrderEvent{
		EventTime: time.UnixMilli(1700000000000).UTC(), Symbol: "ETHUSDT", ClientOrderID: "cid-exact",
		ExchangeOrderID: "1002", ExchangeTradeID: "9002", Side: "BUY",
		OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE",
		OrigQtyDecimal:              "9007199254740994.00000000",
		LastFilledQtyDecimal:        "9007199254740993.00000000",
		LastFilledPriceDecimal:      "0.00000001",
		LastQuoteQtyDecimal:         "90071992.547409930000000000",
		AccumulatedFilledQtyDecimal: "9007199254740993.00000000",
		CumulativeQuoteQtyDecimal:   "90071992.547409930000000000",
		RemainingQtyDecimal:         "1", FeeDecimal: "0.00000001", FeeAsset: "BNB",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.saved) != 1 {
		t.Fatalf("saved events = %d, want 1", len(store.saved))
	}
	got := store.saved[0]
	if got.FillDelta.QtyDecimal != "9007199254740993.00000000" ||
		got.FillDelta.FillPriceDecimal != "0.00000001" ||
		got.FillDelta.QuoteQtyDecimal != "90071992.547409930000000000" ||
		got.FillDelta.FeeDecimal != "0.00000001" || got.FillDelta.FeeAsset != "BNB" {
		t.Fatalf("exact fill = %#v", got.FillDelta)
	}
	if got.OrderState.OrigQtyDecimal != "9007199254740994.00000000" ||
		got.OrderState.ExecutedQtyDecimal != "9007199254740993.00000000" ||
		got.OrderState.RemainingQtyDecimal != "1" ||
		got.OrderState.AvgPriceDecimal != "0.00000001" ||
		got.OrderState.CumulativeQuoteQtyDecimal != "90071992.547409930000000000" {
		t.Fatalf("exact state = %#v", got.OrderState)
	}
}

func TestUserDataIngestorUsesExactQuantityWhenDisplayUnderflows(t *testing.T) {
	store := &userDataStore{open: OpenOrder{
		SessionID: "sess-tiny", PortfolioID: 1, VenueID: 2, Environment: 1, Exchange: 1, Market: 1,
		Side: "BUY", OrderID: "order-tiny", ExchangeOrderID: "1003", ClientOrderID: "cid-tiny", Symbol: "BTCUSDT",
	}}
	err := NewUserDataIngestor(store).Ingest(context.Background(), 2, 1, 1, adapter.UserDataOrderEvent{
		EventTime: time.Now().UTC(), Symbol: "BTCUSDT", ClientOrderID: "cid-tiny",
		ExchangeOrderID: "1003", ExchangeTradeID: "9003", Side: "BUY",
		OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE",
		LastFilledQtyDecimal:   "0.000000000000000001",
		LastFilledPriceDecimal: "1.000000000000000000",
		LastQuoteQtyDecimal:    "0.000000000000000001", AccumulatedFilledQtyDecimal: "0.000000000000000001",
		CumulativeQuoteQtyDecimal: "0.000000000000000001", OrigQtyDecimal: "1.000000000000000000",
		RemainingQtyDecimal: "0.999999999999999999", FeeDecimal: "0", FeeAsset: "BNB",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.saved) != 1 || store.saved[0].EventType != "fill" || store.saved[0].FillDelta.QtyDecimal != "0.000000000000000001" {
		t.Fatalf("tiny exact fill was lost: %+v", store.saved)
	}
}

func TestUserDataIngestorResolvesSameExchangeOrderIDByFullRoute(t *testing.T) {
	store := &routeUserDataStore{opens: []OpenOrder{
		{PortfolioID: 1, VenueID: 2, Environment: 2, Exchange: 1, Market: 1, Side: "BUY", OrderID: "spot-btc", ExchangeOrderID: "777", Symbol: "BTCUSDT"},
		{PortfolioID: 1, VenueID: 2, Environment: 2, Exchange: 1, Market: 2, Side: "BUY", OrderID: "futures-btc", ExchangeOrderID: "777", Symbol: "BTCUSDT"},
		{PortfolioID: 1, VenueID: 2, Environment: 2, Exchange: 1, Market: 1, Side: "BUY", OrderID: "spot-eth", ExchangeOrderID: "777", Symbol: "ETHUSDT"},
	}}
	ingestor := NewUserDataIngestor(store)
	err := ingestor.Ingest(context.Background(), 2, 1, 1, adapter.UserDataOrderEvent{
		EventTime: time.Now().UTC(), Symbol: "ETHUSDT", ExchangeOrderID: "777", Side: "BUY",
		OrderStatus: "CANCELED", ExecutionType: "CANCELED",
		LastFilledQtyDecimal: "0", LastFilledPriceDecimal: "0", LastQuoteQtyDecimal: "0",
		AccumulatedFilledQtyDecimal: "0", CumulativeQuoteQtyDecimal: "0",
		OrigQtyDecimal: "1", RemainingQtyDecimal: "1", FeeDecimal: "0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.saved) != 1 || store.saved[0].OrderID != "spot-eth" {
		t.Fatalf("saved = %#v, want spot ETH route", store.saved)
	}
}
