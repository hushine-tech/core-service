package repository

import (
	"database/sql/driver"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestEvaluateOrderStateTransitionIsMonotonic(t *testing.T) {
	tests := []struct {
		name       string
		status     string
		executed   string
		quote      string
		next       lifecycle.OrderState
		wantApply  bool
		wantRepeat bool
	}{
		{name: "new to partial", status: "NEW", executed: "0", quote: "0", next: lifecycle.OrderState{Status: "PARTIALLY_FILLED", ExecutedQtyDecimal: "0.4", CumulativeQuoteQtyDecimal: "200"}, wantApply: true},
		{name: "duplicate partial", status: "PARTIALLY_FILLED", executed: "0.4", quote: "200", next: lifecycle.OrderState{Status: "PARTIALLY_FILLED", ExecutedQtyDecimal: "0.4", CumulativeQuoteQtyDecimal: "200"}, wantRepeat: true},
		{name: "executed regression", status: "PARTIALLY_FILLED", executed: "0.4", quote: "200", next: lifecycle.OrderState{Status: "PARTIALLY_FILLED", ExecutedQtyDecimal: "0.3", CumulativeQuoteQtyDecimal: "150"}},
		{name: "terminal to late new", status: "FILLED", executed: "1", quote: "500", next: lifecycle.OrderState{Status: "NEW", ExecutedQtyDecimal: "0", CumulativeQuoteQtyDecimal: "0"}},
		{name: "partial to canceled same cumulative", status: "PARTIALLY_FILLED", executed: "0.4", quote: "200", next: lifecycle.OrderState{Status: "CANCELED", ExecutedQtyDecimal: "0.4", CumulativeQuoteQtyDecimal: "200"}, wantApply: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			apply, repeat, err := evaluateOrderStateTransition(tc.status, tc.executed, tc.quote, tc.next)
			if err != nil {
				t.Fatal(err)
			}
			if apply != tc.wantApply || repeat != tc.wantRepeat {
				t.Fatalf("apply=%v repeat=%v, want %v/%v", apply, repeat, tc.wantApply, tc.wantRepeat)
			}
		})
	}
}

func TestLifecycleFillCandidateIncludesMatchedLiquidation(t *testing.T) {
	for _, eventType := range []string{"fill", "liquidation"} {
		event := lifecycle.Event{
			OrderID: "order-1", ExchangeTradeID: "trade-1", EventType: eventType,
			EventSource: lifecycle.EventSourceRESTRecovery,
			FillDelta:   lifecycle.FillDelta{QtyDecimal: "0.000000000000000001"},
		}
		if !isLifecycleFillCandidate(event) {
			t.Fatalf("%s with exact positive quantity must create a canonical fill", eventType)
		}
	}
}

func TestPromoteLifecycleEventFromMatchingRecoverySignal(t *testing.T) {
	now := time.Date(2026, 8, 24, 13, 0, 0, 0, time.UTC)
	event := lifecycle.Event{
		OrderID: "order-1", VenueID: 10, Exchange: 1, Market: 2, EventType: "fill",
		ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1",
		FillDelta: lifecycle.FillDelta{
			ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", Symbol: "ETHUSDT", TradeTime: now,
		},
	}
	signal := lifecycle.RecoverySignal{
		OrderID: "order-1", VenueID: 10, Exchange: 1, Market: 2, Symbol: "ETHUSDT",
		ExchangeOrderID: "ex-1", ExchangeTradeID: "trade-1", EventType: "liquidation", ExchangeEventTime: now,
	}
	promoted, err := promoteLifecycleEventFromSignal(event, signal)
	if err != nil {
		t.Fatalf("promote matching signal: %v", err)
	}
	if promoted.EventType != "liquidation" {
		t.Fatalf("event type = %q, want liquidation", promoted.EventType)
	}
}

func TestRequireLifecycleFillRowRejectsMissingOrder(t *testing.T) {
	if err := requireLifecycleFillRow(driver.RowsAffected(0)); err == nil {
		t.Fatal("missing order must roll back the fill identity transaction")
	}
	if err := requireLifecycleFillRow(driver.RowsAffected(1)); err != nil {
		t.Fatalf("inserted fill row rejected: %v", err)
	}
}

func TestRecoveryResolvedStatusUsesExactQuantities(t *testing.T) {
	status, err := recoveryResolvedStatus(lifecycle.OrderState{
		OrigQtyDecimal: "0.000000000000000001", RemainingQtyDecimal: "0.000000000000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	if status != "FILLED" {
		t.Fatalf("status = %q, want FILLED from exact quantities", status)
	}
}
