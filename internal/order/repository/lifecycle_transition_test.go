package repository

import (
	"database/sql/driver"
	"testing"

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

func TestShouldBackfillOrderFillUsesExactPositiveQuantity(t *testing.T) {
	event := lifecycle.Event{
		OrderID: "order-1", ExchangeTradeID: "trade-1", EventType: "fill",
		FillDelta: lifecycle.FillDelta{QtyDecimal: "0.000000000000000001"},
	}
	if !shouldBackfillOrderFill(event) {
		t.Fatal("exact positive quantity must create a fill even when its display float is zero")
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
		OrigQty: 0, OrigQtyDecimal: "0.000000000000000001",
		RemainingQty: 0, RemainingQtyDecimal: "0.000000000000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	if status != "FILLED" {
		t.Fatalf("status = %q, want FILLED from exact quantities", status)
	}
}
