package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

type scannerStoreStub struct {
	orders          []OpenOrder
	events          []Event
	saveEventErr    error
	markedOrderID   string
	markedAt        time.Time
	resolvedOrderID string
	resolvedState   OrderState
	resolvedAt      time.Time
	signals         []RecoverySignal
	lateSignal      *RecoverySignal
	injectAfterSave int
}

func (s *scannerStoreStub) ListPendingRecoverySignals(_ context.Context, orderID string) ([]RecoverySignal, error) {
	var out []RecoverySignal
	for _, signal := range s.signals {
		if signal.OrderID == orderID {
			out = append(out, signal)
		}
	}
	return out, nil
}

func (s *scannerStoreStub) ListDueOpenOrders(_ context.Context, _ int) ([]OpenOrder, error) {
	return s.orders, nil
}

func (s *scannerStoreStub) SaveLifecycleEvent(_ context.Context, event Event) (Event, error) {
	if s.saveEventErr != nil {
		return Event{}, s.saveEventErr
	}
	for index, signal := range s.signals {
		if signal.OrderID == event.OrderID && signal.ExchangeTradeID == event.ExchangeTradeID {
			event.EventType = signal.EventType
			s.signals = append(s.signals[:index], s.signals[index+1:]...)
			break
		}
	}
	event.EventID = int64(len(s.events) + 1)
	s.events = append(s.events, event)
	if s.lateSignal != nil && len(s.events) == s.injectAfterSave {
		s.signals = append(s.signals, *s.lateSignal)
		s.lateSignal = nil
	}
	return event, nil
}

func TestScannerConsumesForcedEventSignalOnlyAfterLifecycleSave(t *testing.T) {
	now := time.Date(2026, 8, 24, 11, 0, 0, 0, time.UTC)
	order := OpenOrder{
		SessionID: "sess-1", PortfolioID: 1, VenueID: 10, Environment: 2, Exchange: 1, Market: 2,
		Side: "SELL", IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
		ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", OrigQtyDecimal: "0.2",
	}
	store := &scannerStoreStub{
		orders:       []OpenOrder{order},
		saveEventErr: errors.New("lifecycle write failed"),
		signals: []RecoverySignal{{
			OrderID: "order-1", VenueID: 10, Exchange: 1, Market: 2, Symbol: "ETHUSDT",
			ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", EventType: "liquidation", ExchangeEventTime: now,
		}},
	}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "SELL", Status: "FILLED",
			OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "2500", CumulativeQuoteQtyDecimal: "500", UpdatedAt: now,
		},
		trades: []FillDelta{{
			ExchangeTradeID: "trade-1", ExchangeOrderID: "ex-1", Symbol: "ETHUSDT",
			QtyDecimal: "0.2", FillPriceDecimal: "2500", QuoteQtyDecimal: "500", FeeDecimal: "0", TradeTime: now,
		}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if !errors.Is(err, store.saveEventErr) || written != 0 || len(store.events) != 0 {
		t.Fatalf("written=%d events=%+v err=%v, want zero writes and lifecycle error", written, store.events, err)
	}
	if len(store.signals) != 1 {
		t.Fatalf("signal deleted before matching lifecycle save: %+v", store.signals)
	}
}

func (s *scannerStoreStub) MarkRecoveryExpired(_ context.Context, orderID string, forceClosedAt time.Time, _ string) error {
	s.markedOrderID = orderID
	s.markedAt = forceClosedAt
	return nil
}

func (s *scannerStoreStub) MarkRecoveryResolved(_ context.Context, orderID string, state OrderState, resolvedAt time.Time) error {
	for _, signal := range s.signals {
		if signal.OrderID == orderID {
			return ErrPendingRecoverySignal
		}
	}
	s.resolvedOrderID = orderID
	s.resolvedState = state
	s.resolvedAt = resolvedAt
	return nil
}

func TestScannerDoesNotResolveWhenSignalArrivesAfterSnapshotList(t *testing.T) {
	now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	order := OpenOrder{
		SessionID: "sess-late", PortfolioID: 1, VenueID: 10, UserID: 30,
		Environment: 2, Exchange: 1, Market: 2, Side: "SELL",
		IntentID: "intent-late", AttemptID: "attempt-late", OrderID: "order-late",
		ExchangeOrderID: "ex-late", ClientOrderID: "client-late", Symbol: "ETHUSDT", OrigQtyDecimal: "0.2",
	}
	lateSignal := RecoverySignal{
		OrderID: order.OrderID, VenueID: order.VenueID, Exchange: order.Exchange, Market: order.Market,
		Symbol: order.Symbol, ExchangeOrderID: order.ExchangeOrderID, ExchangeTradeID: "9001",
		EventType: "liquidation", ExchangeEventTime: now,
	}
	store := &scannerStoreStub{orders: []OpenOrder{order}, lateSignal: &lateSignal, injectAfterSave: 1}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID: order.ExchangeOrderID, ClientOrderID: order.ClientOrderID,
			Symbol: order.Symbol, Side: order.Side, Status: "FILLED",
			OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "2500", CumulativeQuoteQtyDecimal: "500", UpdatedAt: now,
		},
		trades: []FillDelta{{
			ExchangeTradeID: "9002", ExchangeOrderID: order.ExchangeOrderID, Symbol: order.Symbol,
			QtyDecimal: "0.2", FillPriceDecimal: "2500", QuoteQtyDecimal: "500", FeeDecimal: "0", TradeTime: now,
		}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 2 || len(store.events) != 2 {
		t.Fatalf("written=%d events=%+v, want unrelated fill and state durable", written, store.events)
	}
	if store.resolvedOrderID != "" {
		t.Fatalf("late signal allowed recovery resolution: %q", store.resolvedOrderID)
	}
	if len(store.signals) != 1 || store.signals[0].ExchangeTradeID != "9001" {
		t.Fatalf("late signal was lost: %+v", store.signals)
	}
}

type stateReaderStub struct {
	state     OrderState
	trades    []FillDelta
	queryErr  error
	tradeErr  error
	cancelErr error

	queryHits    int
	snapshotHits int
	cancelHits   int
	tradeOrder   OpenOrder
}

func (r *stateReaderStub) QueryRecoverySnapshot(_ context.Context, order OpenOrder) (OrderState, []FillDelta, error) {
	r.snapshotHits++
	r.tradeOrder = order
	if r.queryErr != nil {
		return OrderState{}, nil, r.queryErr
	}
	if r.tradeErr != nil {
		return r.state, nil, r.tradeErr
	}
	// A coherent reader uses the authoritative order response identity for its
	// trade query when recovery began from clientOrderId alone.
	if r.state.ExchangeOrderID != "" {
		r.tradeOrder.ExchangeOrderID = r.state.ExchangeOrderID
	}
	return r.state, r.trades, nil
}

func TestScannerUsesOneCoherentRecoverySnapshot(t *testing.T) {
	now := time.Now().UTC()
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID: "sess-1", PortfolioID: 1, VenueID: 10, Exchange: 1, Market: 2,
		IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
		ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "0.2",
	}}}
	reader := &stateReaderStub{
		state:  OrderState{ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED", OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0", AvgPriceDecimal: "2999.95", CumulativeQuoteQtyDecimal: "599.99", UpdatedAt: now},
		trades: []FillDelta{{ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", QuoteQtyDecimal: "599.99", FeeDecimal: "0", TradeTime: now}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 2 || reader.snapshotHits != 1 || reader.queryHits != 0 {
		t.Fatalf("written=%d snapshot=%d query=%d, want 2/1/0", written, reader.snapshotHits, reader.queryHits)
	}
}

func (r *stateReaderStub) CancelOrder(_ context.Context, _ OpenOrder) (CancelResult, error) {
	r.cancelHits++
	return CancelResult{ExchangeOrderID: r.state.ExchangeOrderID, Status: "CANCELED"}, r.cancelErr
}

func TestScannerWritesFillLifecycleEvent(t *testing.T) {
	now := time.Now().UTC()
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         10,
		Environment:     0,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "BUY",
		IntentID:        "intent-1",
		AttemptID:       "attempt-1",
		OrderID:         "order-1",
		ExchangeOrderID: "ex-1",
		ClientOrderID:   "client-1",
		Symbol:          "ETHUSDT",
		OrigQtyDecimal:  "0.2",
	}}}
	reader := &stateReaderStub{
		state:  OrderState{ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED", OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0", AvgPriceDecimal: "3000", CumulativeQuoteQtyDecimal: "600"},
		trades: []FillDelta{{ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", FeeDecimal: "0", QuoteQtyDecimal: "600", TradeTime: now}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 2 || len(store.events) != 2 {
		t.Fatalf("written=%d events=%d, want fill + terminal", written, len(store.events))
	}
	event := store.events[0]
	if event.EventType != "fill" || event.ExchangeTradeID != "trade-1" || event.OrderStatus != "FILLED" {
		t.Fatalf("event = %+v, want fill lifecycle event", event)
	}
	if event.EventSource != EventSourceRESTRecovery {
		t.Fatalf("event_source = %q, want %s", event.EventSource, EventSourceRESTRecovery)
	}
	if event.PositionSide != 0 {
		t.Fatalf("position_side = %d, want BOTH/0 to be valid", event.PositionSide)
	}
	terminal := store.events[1]
	if terminal.EventType != "terminal" || terminal.EventSource != EventSourceRESTRecovery || terminal.OrderStatus != "FILLED" {
		t.Fatalf("terminal event = %+v, want rest_recovery FILLED terminal", terminal)
	}
	if store.resolvedOrderID != "order-1" {
		t.Fatalf("resolved order_id=%q, want order-1", store.resolvedOrderID)
	}
}

func TestScannerDoesNotWriteInconsistentRawRecoveryFacts(t *testing.T) {
	now := time.Now().UTC()
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID: "sess-1", PortfolioID: 1, VenueID: 10, Environment: 1, Exchange: 1, Market: 2,
		Side: "BUY", IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
		ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", OrigQtyDecimal: "0.2",
	}}}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
			OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "2499.95", CumulativeQuoteQtyDecimal: "499.99", UpdatedAt: now,
		},
		trades: []FillDelta{{
			ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT",
			QtyDecimal: "0.2", FillPriceDecimal: "2500", QuoteQtyDecimal: "499.98",
			FeeDecimal: "0.01", FeeAsset: "USDT", TradeTime: now,
		}},
	}
	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 0 || len(store.events) != 0 || store.resolvedOrderID != "" {
		t.Fatalf("inconsistent raw facts became lifecycle authority: written=%d events=%+v resolved=%q", written, store.events, store.resolvedOrderID)
	}
}

func TestScannerKeepsRecoveryPendingWhenSignalHasNoMatchingFill(t *testing.T) {
	now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	order := OpenOrder{
		SessionID: "sess-1", PortfolioID: 1, VenueID: 10, Environment: 2, Exchange: 1, Market: 2,
		Side: "SELL", IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
		ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", OrigQtyDecimal: "0.2",
	}
	store := &scannerStoreStub{
		orders: []OpenOrder{order},
		signals: []RecoverySignal{{
			OrderID: "order-1", VenueID: 10, Exchange: 1, Market: 2, Symbol: "ETHUSDT",
			ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-expected", EventType: "liquidation", ExchangeEventTime: now,
		}},
	}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "SELL", Status: "FILLED",
			OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "2500", CumulativeQuoteQtyDecimal: "500", UpdatedAt: now,
		},
		trades: []FillDelta{{
			ExchangeTradeID: "trade-other", ExchangeOrderID: "ex-1", Symbol: "ETHUSDT",
			QtyDecimal: "0.2", FillPriceDecimal: "2500", QuoteQtyDecimal: "500", FeeDecimal: "0", TradeTime: now,
		}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 0 || len(store.events) != 0 || store.resolvedOrderID != "" || len(store.signals) != 1 {
		t.Fatalf("unmatched signal settled authority: written=%d events=%+v resolved=%q signal=%+v", written, store.events, store.resolvedOrderID, store.signals[0])
	}
}

func TestScannerReportsAcceptedSpotOrderForAuthoritativeWalletRepair(t *testing.T) {
	now := time.Now().UTC()
	order := OpenOrder{
		SessionID: "spot-session", PortfolioID: 1, VenueID: 10,
		Environment: 1, Exchange: 1, Market: 1, Side: "BUY",
		IntentID: "intent-1", AttemptID: "attempt-1", OrderID: "order-1",
		ExchangeOrderID: "ex-1", ClientOrderID: "cid-1", Symbol: "BTCUSDT", OrigQtyDecimal: "0.01000000",
	}
	store := &scannerStoreStub{orders: []OpenOrder{order}}
	reader := &stateReaderStub{state: OrderState{
		ExchangeOrderID: "ex-1", ClientOrderID: "cid-1", Symbol: "BTCUSDT", Side: "BUY", Status: "NEW",
		OrigQtyDecimal: "0.01000000", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "0.01000000", AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0",
		UpdatedAt: now,
	}}
	var observed []OpenOrder
	scanner := NewScanner(store, reader, ScannerConfig{OnAuthoritativeState: func(_ context.Context, got OpenOrder, state OrderState) error {
		observed = append(observed, got)
		if state.Status != "NEW" {
			t.Fatalf("observed state = %+v, want NEW", state)
		}
		return nil
	}})

	written, err := scanner.ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 0 || len(observed) != 1 || observed[0].OrderID != order.OrderID {
		t.Fatalf("written=%d observed=%+v, want accepted Spot order observed once", written, observed)
	}
}

func TestHasCompleteFillDetailsUsesExactDecimals(t *testing.T) {
	state := OrderState{ExecutedQtyDecimal: "0.300000000000000001"}
	trades := []FillDelta{{QtyDecimal: "0.300000000000000000"}}
	if hasCompleteFillDetails(OpenOrder{}, state, trades) {
		t.Fatal("binary-float-equal but exact-decimal-incomplete trades were accepted")
	}
}

func TestScannerQuantityDecisionsUseExactDecimals(t *testing.T) {
	tinyFill := OrderState{Status: "PARTIALLY_FILLED", ExecutedQtyDecimal: "0.000000000000000001"}
	if !hasFillDelta(tinyFill) {
		t.Fatal("exact positive execution must trigger REST trade recovery when display quantity underflows")
	}
	terminal := OrderState{
		OrigQtyDecimal: "1.000000000000000000", ExecutedQtyDecimal: "1.000000000000000000",
		RemainingQtyDecimal: "0.000000000000000000",
	}
	if !isTerminalOrderState(terminal) || terminalOrderStatus(terminal) != "FILLED" {
		t.Fatalf("exact terminal state not recognized: %+v", terminal)
	}
}

func TestScannerQueriesTradesWithRecoveredExchangeOrderID(t *testing.T) {
	now := time.Now().UTC()
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:      "sess-1",
		PortfolioID:    1,
		VenueID:        10,
		Environment:    2,
		Exchange:       1,
		Market:         1,
		PositionSide:   0,
		Side:           "BUY",
		IntentID:       "intent-1",
		AttemptID:      "attempt-1",
		OrderID:        "order-1",
		ClientOrderID:  "client-1",
		Symbol:         "ETHUSDT",
		OrigQtyDecimal: "0.2",
	}}}
	reader := &stateReaderStub{
		state:  OrderState{ExchangeOrderID: "ex-from-query", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED", OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0", AvgPriceDecimal: "3000", CumulativeQuoteQtyDecimal: "600"},
		trades: []FillDelta{{ExchangeOrderID: "ex-from-query", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", FeeDecimal: "0", QuoteQtyDecimal: "600", TradeTime: now}},
	}

	if _, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now); err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if reader.tradeOrder.ExchangeOrderID != "ex-from-query" {
		t.Fatalf("trade query exchange_order_id = %q, want recovered exchange id", reader.tradeOrder.ExchangeOrderID)
	}
}

func TestScannerMarksTerminalRecoveredOrderResolved(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         10,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "BUY",
		IntentID:        "intent-1",
		AttemptID:       "attempt-1",
		OrderID:         "order-1",
		ExchangeOrderID: "ex-1",
		ClientOrderID:   "client-1",
		Symbol:          "ETHUSDT",
		OrigQtyDecimal:  "0.5",
		RecoveryStatus:  "PARTIALLY_FILLED",
	}}}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID:           "ex-1",
			ClientOrderID:             "client-1",
			Symbol:                    "ETHUSDT",
			Side:                      "BUY",
			Status:                    "FILLED",
			OrigQtyDecimal:            "0.5",
			ExecutedQtyDecimal:        "0.5",
			RemainingQtyDecimal:       "0",
			AvgPriceDecimal:           "3000",
			CumulativeQuoteQtyDecimal: "1500",
			UpdatedAt:                 now,
		},
		trades: []FillDelta{
			{ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "2990", FeeDecimal: "0", QuoteQtyDecimal: "598", TradeTime: now.Add(-time.Minute)},
			{ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-2", Symbol: "ETHUSDT", QtyDecimal: "0.3", FillPriceDecimal: "3006.6667", FeeDecimal: "0", QuoteQtyDecimal: "902", TradeTime: now},
		},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 3 || len(store.events) != 3 {
		t.Fatalf("written=%d events=%d, want 2 fill events + terminal event", written, len(store.events))
	}
	terminal := store.events[2]
	if terminal.EventType != "terminal" || terminal.EventSource != EventSourceRESTRecovery || terminal.OrderStatus != "FILLED" {
		t.Fatalf("terminal event = %+v, want rest_recovery FILLED terminal", terminal)
	}
	if store.resolvedOrderID != "order-1" || store.resolvedState.Status != "FILLED" || !store.resolvedAt.Equal(now) {
		t.Fatalf("resolved order_id=%q state=%+v at=%s, want order-1 FILLED at %s", store.resolvedOrderID, store.resolvedState, store.resolvedAt, now)
	}
}

func TestScannerKeepsTerminalOrderRecoverableWhenTradesIncomplete(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         10,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "BUY",
		IntentID:        "intent-1",
		AttemptID:       "attempt-1",
		OrderID:         "order-1",
		ExchangeOrderID: "ex-1",
		ClientOrderID:   "client-1",
		Symbol:          "ETHUSDT",
		OrigQtyDecimal:  "0.5",
		RecoveryStatus:  "PARTIALLY_FILLED",
	}}}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID:           "ex-1",
			ClientOrderID:             "client-1",
			Symbol:                    "ETHUSDT",
			Side:                      "BUY",
			Status:                    "FILLED",
			OrigQtyDecimal:            "0.5",
			ExecutedQtyDecimal:        "0.5",
			RemainingQtyDecimal:       "0",
			AvgPriceDecimal:           "3000",
			CumulativeQuoteQtyDecimal: "1500",
			UpdatedAt:                 now,
		},
		trades: []FillDelta{
			{ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "2990", FeeDecimal: "0", QuoteQtyDecimal: "598", TradeTime: now.Add(-time.Minute)},
		},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 0 || len(store.events) != 0 {
		t.Fatalf("written=%d events=%d, want no events until trade qty covers executed_qty", written, len(store.events))
	}
	if store.resolvedOrderID != "" {
		t.Fatalf("resolved order_id=%q, want order to remain recoverable", store.resolvedOrderID)
	}
}

func TestScannerRestRecoveryCompletesPartialOrderWithMockBinance(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/order":
			if r.URL.Query().Get("symbol") != "ETHUSDT" {
				t.Fatalf("symbol = %q, want ETHUSDT", r.URL.Query().Get("symbol"))
			}
			if r.URL.Query().Get("origClientOrderId") != "client-1" {
				t.Fatalf("origClientOrderId = %q, want client-1", r.URL.Query().Get("origClientOrderId"))
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{
				"orderId":9001,
				"clientOrderId":"client-1",
				"symbol":"ETHUSDT",
				"side":"BUY",
				"status":"FILLED",
				"origQty":"0.5",
				"executedQty":"0.5",
				"avgPrice":"3006",
				"cumQuote":"1503",
				"updateTime":%d
			}`, now.UnixMilli())))
		case "/fapi/v1/userTrades":
			if r.URL.Query().Get("orderId") != "9001" {
				t.Fatalf("orderId = %q, want 9001", r.URL.Query().Get("orderId"))
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`[
				{"id":7001,"orderId":9001,"symbol":"ETHUSDT","price":"2990","qty":"0.2","quoteQty":"597.99","commission":"0.1196","commissionAsset":"USDT","time":%d},
				{"id":7002,"orderId":9001,"symbol":"ETHUSDT","price":"3016.66666667","qty":"0.3","quoteQty":"905.01","commission":"0.1810","commissionAsset":"USDT","time":%d}
			]`, now.Add(-time.Minute).UnixMilli(), now.UnixMilli())))
		default:
			t.Fatalf("unexpected mock Binance path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         10,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "BUY",
		IntentID:        "intent-1",
		AttemptID:       "attempt-1",
		OrderID:         "order-1",
		ClientOrderID:   "client-1",
		ExchangeOrderID: "9001",
		Symbol:          "ETHUSDT",
		OrigQtyDecimal:  "0.5",
		RecoveryStatus:  "PARTIALLY_FILLED",
	}}}
	reader := &mockBinanceRESTReader{baseURL: srv.URL, client: srv.Client()}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if reader.orderHits != 1 || reader.tradeHits != 1 {
		t.Fatalf("mock Binance hits order=%d trades=%d, want 1/1", reader.orderHits, reader.tradeHits)
	}
	if written != 3 || len(store.events) != 3 {
		t.Fatalf("written=%d events=%d, want 2 fill events + terminal", written, len(store.events))
	}
	if store.events[0].ExchangeTradeID != "7001" || store.events[1].ExchangeTradeID != "7002" {
		t.Fatalf("fill events = %+v, want two mock Binance trades", store.events[:2])
	}
	terminal := store.events[2]
	if terminal.EventType != "terminal" || terminal.OrderStatus != "FILLED" || terminal.OrderState.ExecutedQtyDecimal != "0.5" {
		t.Fatalf("terminal event = %+v, want final FILLED state", terminal)
	}
	if store.resolvedOrderID != "order-1" || store.resolvedState.ExchangeOrderID != "9001" || !store.resolvedAt.Equal(now) {
		t.Fatalf("resolved order_id=%q state=%+v at=%s, want recovered mock Binance terminal", store.resolvedOrderID, store.resolvedState, store.resolvedAt)
	}
}

func TestScannerForceClosesExpiredRecoveryOrder(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:          "sess-1",
		PortfolioID:        1,
		VenueID:            10,
		Environment:        2,
		Exchange:           1,
		Market:             2,
		PositionSide:       0,
		Side:               "BUY",
		IntentID:           "intent-1",
		AttemptID:          "attempt-1",
		OrderID:            "order-1",
		ExchangeOrderID:    "ex-1",
		ClientOrderID:      "client-1",
		Symbol:             "ETHUSDT",
		OrigQtyDecimal:     "0.5",
		RecoveryStatus:     "PARTIALLY_FILLED",
		RecoveryDeadlineAt: now.Add(-time.Second),
	}}}
	reader := &stateReaderStub{
		state: OrderState{
			ExchangeOrderID:           "ex-1",
			ClientOrderID:             "client-1",
			Symbol:                    "ETHUSDT",
			Side:                      "BUY",
			Status:                    "CANCELED",
			OrigQtyDecimal:            "0.5",
			ExecutedQtyDecimal:        "0.2",
			RemainingQtyDecimal:       "0.3",
			AvgPriceDecimal:           "3000",
			CumulativeQuoteQtyDecimal: "600",
			UpdatedAt:                 now,
		},
		trades: []FillDelta{{
			ExchangeOrderID:  "ex-1",
			ExchangeTradeID:  "trade-1",
			Symbol:           "ETHUSDT",
			QtyDecimal:       "0.2",
			FillPriceDecimal: "3000",
			FeeDecimal:       "0",
			QuoteQtyDecimal:  "600",
			TradeTime:        now.Add(-time.Minute),
		}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if reader.cancelHits != 1 || reader.snapshotHits != 1 {
		t.Fatalf("cancel_hits=%d snapshot_hits=%d, want 1/1", reader.cancelHits, reader.snapshotHits)
	}
	if written != 2 || len(store.events) != 2 {
		t.Fatalf("written=%d events=%d, want fill + terminal", written, len(store.events))
	}
	if store.events[0].EventType != "fill" || store.events[0].EventSource != EventSourceForceClose {
		t.Fatalf("fill event = %+v, want force_close fill", store.events[0])
	}
	terminal := store.events[1]
	if terminal.EventType != "terminal" || terminal.EventSource != EventSourceForceClose || terminal.OrderStatus != "RECOVERY_EXPIRED" {
		t.Fatalf("terminal event = %+v, want RECOVERY_EXPIRED force_close terminal", terminal)
	}
	if !terminal.OccurredAt.Equal(now) {
		t.Fatalf("terminal occurred_at = %s, want %s", terminal.OccurredAt, now)
	}
	if store.markedOrderID != "order-1" || !store.markedAt.Equal(now) {
		t.Fatalf("marked recovery expired order_id=%q at=%s, want order-1/%s", store.markedOrderID, store.markedAt, now)
	}
}

func TestScannerQueriesFinalStateWhenForceCloseCancelFails(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:          "sess-1",
		PortfolioID:        1,
		VenueID:            10,
		Environment:        2,
		Exchange:           1,
		Market:             2,
		PositionSide:       0,
		Side:               "BUY",
		IntentID:           "intent-1",
		AttemptID:          "attempt-1",
		OrderID:            "order-1",
		ExchangeOrderID:    "ex-1",
		ClientOrderID:      "client-1",
		Symbol:             "ETHUSDT",
		OrigQtyDecimal:     "0.5",
		RecoveryStatus:     "OPEN",
		RecoveryDeadlineAt: now.Add(-time.Second),
	}}}
	reader := &stateReaderStub{
		state:     OrderState{ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "CANCELED", OrigQtyDecimal: "0.5", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "0.5", AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0", UpdatedAt: now},
		cancelErr: errors.New("cancel failed"),
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if written != 1 || reader.cancelHits != 1 || reader.snapshotHits != 1 {
		t.Fatalf("written=%d cancel_hits=%d snapshot_hits=%d, want terminal after failed cancel", written, reader.cancelHits, reader.snapshotHits)
	}
	if store.events[0].EventType != "terminal" || store.events[0].OrderStatus != "RECOVERY_EXPIRED" {
		t.Fatalf("terminal event = %+v", store.events[0])
	}
	if store.markedOrderID != "order-1" {
		t.Fatalf("marked recovery expired order_id=%q, want order-1", store.markedOrderID)
	}
}

func TestScannerBackoffsWhenForceCloseCancelFailsAndOrderStillOpen(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:          "sess-1",
		PortfolioID:        1,
		VenueID:            10,
		Environment:        2,
		Exchange:           1,
		Market:             2,
		PositionSide:       0,
		Side:               "BUY",
		IntentID:           "intent-1",
		AttemptID:          "attempt-1",
		OrderID:            "order-1",
		ExchangeOrderID:    "ex-1",
		ClientOrderID:      "client-1",
		Symbol:             "ETHUSDT",
		OrigQtyDecimal:     "0.3",
		RecoveryStatus:     "OPEN",
		RecoveryDeadlineAt: now.Add(-time.Second),
	}}}
	reader := &stateReaderStub{
		state:     OrderState{ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "NEW", OrigQtyDecimal: "0.3", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "0.3", AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0", UpdatedAt: now},
		cancelErr: errors.New("cancel failed"),
	}
	scanner := NewScanner(store, reader, ScannerConfig{InitialBackoff: time.Minute})

	written, err := scanner.ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("first ScanOnce: %v", err)
	}
	if written != 0 || len(store.events) != 0 || store.markedOrderID != "" {
		t.Fatalf("force-close should not finalize open order after cancel failure: written=%d events=%d marked=%q", written, len(store.events), store.markedOrderID)
	}
	if _, err := scanner.ScanOnce(context.Background(), now.Add(10*time.Second)); err != nil {
		t.Fatalf("second ScanOnce: %v", err)
	}
	if reader.cancelHits != 1 {
		t.Fatalf("cancel hits = %d, want venue backoff to skip retry", reader.cancelHits)
	}
}

func TestScannerBackoffsWhenForceCloseCancelAndQueryFail(t *testing.T) {
	now := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:          "sess-1",
		PortfolioID:        1,
		VenueID:            10,
		Environment:        2,
		Exchange:           1,
		Market:             2,
		PositionSide:       0,
		Side:               "BUY",
		IntentID:           "intent-1",
		AttemptID:          "attempt-1",
		OrderID:            "order-1",
		ExchangeOrderID:    "ex-1",
		Symbol:             "ETHUSDT",
		RecoveryStatus:     "OPEN",
		RecoveryDeadlineAt: now.Add(-time.Second),
	}}}
	reader := &stateReaderStub{
		cancelErr: errors.New("cancel failed"),
		queryErr:  errors.New("query failed"),
	}
	scanner := NewScanner(store, reader, ScannerConfig{InitialBackoff: time.Minute})

	written, err := scanner.ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("first ScanOnce: %v", err)
	}
	if written != 0 || reader.cancelHits != 1 || reader.snapshotHits != 1 {
		t.Fatalf("written=%d cancel_hits=%d snapshot_hits=%d, want failed force-close attempt", written, reader.cancelHits, reader.snapshotHits)
	}
	if _, err := scanner.ScanOnce(context.Background(), now.Add(10*time.Second)); err != nil {
		t.Fatalf("second ScanOnce: %v", err)
	}
	if reader.cancelHits != 1 {
		t.Fatalf("cancel hits = %d, want venue backoff to skip retry", reader.cancelHits)
	}
}

func TestValidateEventRouteFactsAllowsPositionSideBoth(t *testing.T) {
	err := ValidateEventRouteFacts(Event{
		SessionID:    "sess-1",
		PortfolioID:  1,
		VenueID:      10,
		Environment:  0,
		Exchange:     1,
		Market:       2,
		PositionSide: 0,
		Side:         "BUY",
		EventType:    "fill",
		EventSource:  EventSourceRESTRecovery,
		OrderStatus:  "FILLED",
		FillDelta:    FillDelta{Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", FeeDecimal: "0", QuoteQtyDecimal: "600"},
		OrderState:   OrderState{Symbol: "ETHUSDT", Status: "FILLED"},
		OccurredAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("ValidateEventRouteFacts: %v", err)
	}
}

func TestScannerRejectsLifecycleEventWithoutRouteFacts(t *testing.T) {
	now := time.Now().UTC()
	store := &scannerStoreStub{orders: []OpenOrder{{
		SessionID:       "sess-1",
		PortfolioID:     1,
		VenueID:         10,
		Side:            "BUY",
		ExchangeOrderID: "ex-1",
		ClientOrderID:   "client-1",
		Symbol:          "ETHUSDT",
		OrigQtyDecimal:  "0.2",
	}}}
	reader := &stateReaderStub{
		state:  OrderState{ExchangeOrderID: "ex-1", ClientOrderID: "client-1", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED", OrigQtyDecimal: "0.2", ExecutedQtyDecimal: "0.2", RemainingQtyDecimal: "0", AvgPriceDecimal: "3000", CumulativeQuoteQtyDecimal: "600"},
		trades: []FillDelta{{ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", FeeDecimal: "0", QuoteQtyDecimal: "600", TradeTime: now}},
	}

	written, err := NewScanner(store, reader, ScannerConfig{}).ScanOnce(context.Background(), now)
	if err == nil {
		t.Fatal("expected missing route facts to fail closed")
	}
	if written != 0 || len(store.events) != 0 {
		t.Fatalf("written=%d events=%d, want no ambiguous lifecycle event", written, len(store.events))
	}
}

func TestValidateEventRouteFactsRejectsMissingSymbol(t *testing.T) {
	err := ValidateEventRouteFacts(Event{
		SessionID:    "sess-1",
		PortfolioID:  1,
		VenueID:      10,
		Environment:  0,
		Exchange:     1,
		Market:       2,
		PositionSide: 0,
		Side:         "BUY",
		EventType:    "fill",
		EventSource:  EventSourceRESTRecovery,
		OrderStatus:  "FILLED",
		OccurredAt:   time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("expected missing symbol to be rejected")
	}
}

func TestValidateEventRouteFactsRejectsUnsupportedEventSource(t *testing.T) {
	err := ValidateEventRouteFacts(Event{
		SessionID:    "sess-1",
		PortfolioID:  1,
		VenueID:      10,
		Environment:  0,
		Exchange:     1,
		Market:       2,
		PositionSide: 0,
		Side:         "BUY",
		EventType:    "fill",
		EventSource:  "unknown",
		OrderStatus:  "FILLED",
		FillDelta:    FillDelta{Symbol: "ETHUSDT", QtyDecimal: "0.2", FillPriceDecimal: "3000", FeeDecimal: "0", QuoteQtyDecimal: "600"},
		OccurredAt:   time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("expected unsupported event source to be rejected")
	}
}

func TestScannerBackoffAfterVenueFailure(t *testing.T) {
	now := time.Now().UTC()
	store := &scannerStoreStub{orders: []OpenOrder{{VenueID: 10, OrderID: "order-1"}}}
	reader := &stateReaderStub{queryErr: errors.New("venue down")}
	scanner := NewScanner(store, reader, ScannerConfig{InitialBackoff: time.Minute})

	if _, err := scanner.ScanOnce(context.Background(), now); err != nil {
		t.Fatalf("first ScanOnce: %v", err)
	}
	if _, err := scanner.ScanOnce(context.Background(), now.Add(10*time.Second)); err != nil {
		t.Fatalf("second ScanOnce: %v", err)
	}
	if reader.snapshotHits != 1 {
		t.Fatalf("snapshot hits = %d, want 1 due to venue backoff", reader.snapshotHits)
	}
}

type mockBinanceRESTReader struct {
	baseURL string
	client  *http.Client

	orderHits int
	tradeHits int
}

func (r *mockBinanceRESTReader) QueryOrder(ctx context.Context, order OpenOrder) (OrderState, error) {
	r.orderHits++
	params := url.Values{}
	params.Set("symbol", order.Symbol)
	if order.ClientOrderID != "" {
		params.Set("origClientOrderId", order.ClientOrderID)
	} else {
		params.Set("orderId", order.ExchangeOrderID)
	}
	var raw struct {
		OrderID       int64  `json:"orderId"`
		ClientOrderID string `json:"clientOrderId"`
		Symbol        string `json:"symbol"`
		Side          string `json:"side"`
		Status        string `json:"status"`
		OrigQty       string `json:"origQty"`
		ExecutedQty   string `json:"executedQty"`
		AvgPrice      string `json:"avgPrice"`
		CumQuote      string `json:"cumQuote"`
		UpdateTime    int64  `json:"updateTime"`
	}
	if err := r.getJSON(ctx, "/fapi/v1/order", params, &raw); err != nil {
		return OrderState{}, err
	}
	remainingQty, err := subtractMockBinanceDecimal(raw.OrigQty, raw.ExecutedQty)
	if err != nil {
		return OrderState{}, err
	}
	return OrderState{
		ExchangeOrderID:           strconv.FormatInt(raw.OrderID, 10),
		ClientOrderID:             raw.ClientOrderID,
		Symbol:                    raw.Symbol,
		Side:                      raw.Side,
		Status:                    raw.Status,
		OrigQtyDecimal:            raw.OrigQty,
		ExecutedQtyDecimal:        raw.ExecutedQty,
		RemainingQtyDecimal:       remainingQty,
		AvgPriceDecimal:           raw.AvgPrice,
		CumulativeQuoteQtyDecimal: raw.CumQuote,
		UpdatedAt:                 time.UnixMilli(raw.UpdateTime).UTC(),
	}, nil
}

func (r *mockBinanceRESTReader) QueryTrades(ctx context.Context, order OpenOrder) ([]FillDelta, error) {
	r.tradeHits++
	params := url.Values{}
	params.Set("symbol", order.Symbol)
	params.Set("orderId", order.ExchangeOrderID)
	var raw []struct {
		ID              int64  `json:"id"`
		OrderID         int64  `json:"orderId"`
		Symbol          string `json:"symbol"`
		Price           string `json:"price"`
		Qty             string `json:"qty"`
		QuoteQty        string `json:"quoteQty"`
		Commission      string `json:"commission"`
		CommissionAsset string `json:"commissionAsset"`
		Time            int64  `json:"time"`
	}
	if err := r.getJSON(ctx, "/fapi/v1/userTrades", params, &raw); err != nil {
		return nil, err
	}
	out := make([]FillDelta, 0, len(raw))
	for _, item := range raw {
		out = append(out, FillDelta{
			ExchangeTradeID:  strconv.FormatInt(item.ID, 10),
			ExchangeOrderID:  strconv.FormatInt(item.OrderID, 10),
			Symbol:           item.Symbol,
			QtyDecimal:       item.Qty,
			FillPriceDecimal: item.Price,
			FeeDecimal:       item.Commission,
			QuoteQtyDecimal:  item.QuoteQty,
			FeeAsset:         item.CommissionAsset,
			TradeTime:        time.UnixMilli(item.Time).UTC(),
		})
	}
	return out, nil
}

func (r *mockBinanceRESTReader) QueryRecoverySnapshot(ctx context.Context, order OpenOrder) (OrderState, []FillDelta, error) {
	state, err := r.QueryOrder(ctx, order)
	if err != nil {
		return OrderState{}, nil, err
	}
	tradeOrder := order
	tradeOrder.ExchangeOrderID = state.ExchangeOrderID
	trades, err := r.QueryTrades(ctx, tradeOrder)
	return state, trades, err
}

func (r *mockBinanceRESTReader) getJSON(ctx context.Context, path string, params url.Values, out any) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, r.baseURL+path+"?"+params.Encode(), nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func subtractMockBinanceDecimal(leftRaw, rightRaw string) (string, error) {
	left, leftOK := new(big.Rat).SetString(leftRaw)
	right, rightOK := new(big.Rat).SetString(rightRaw)
	if !leftOK || !rightOK {
		return "", fmt.Errorf("invalid mock Binance decimal")
	}
	value := new(big.Rat).Sub(left, right)
	if value.Sign() < 0 {
		return "", fmt.Errorf("negative mock Binance decimal result")
	}
	return exactTestDecimal(value), nil
}

func multiplyMockBinanceDecimal(leftRaw, rightRaw string) (string, error) {
	left, leftOK := new(big.Rat).SetString(leftRaw)
	right, rightOK := new(big.Rat).SetString(rightRaw)
	if !leftOK || !rightOK {
		return "", fmt.Errorf("invalid mock Binance decimal")
	}
	return exactTestDecimal(new(big.Rat).Mul(left, right)), nil
}

func exactTestDecimal(value *big.Rat) string {
	raw := strings.TrimRight(strings.TrimRight(value.FloatString(18), "0"), ".")
	if raw == "" {
		return "0"
	}
	return raw
}
