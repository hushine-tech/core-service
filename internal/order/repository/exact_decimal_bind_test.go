package repository

import (
	"database/sql"
	"testing"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestOrderRepositoryExactDecimalBind(t *testing.T) {
	price := "0.00000001"
	intentValues, err := orderIntentDecimalBinds(OrderIntent{
		RequestedQty:          9007199254740992,
		RequestedQtyDecimal:   "9007199254740993.00000000",
		RequestedPrice:        0.00000001,
		RequestedPriceDecimal: &price,
	})
	if err != nil {
		t.Fatalf("orderIntentDecimalBinds: %v", err)
	}
	assertExactBindValues(t, intentValues, []any{"9007199254740993.00000000", "0.00000001"})

	attemptValues, err := orderAttemptDecimalBinds(OrderAttempt{
		RequestedQty:          9007199254740992,
		RequestedQtyDecimal:   "9007199254740993.00000000",
		RequestedPrice:        0.00000001,
		RequestedPriceDecimal: &price,
		MarkPrice:             50000,
		MarkPriceDecimal:      "50000.00000000",
	})
	if err != nil {
		t.Fatalf("orderAttemptDecimalBinds: %v", err)
	}
	assertExactBindValues(t, attemptValues, []any{"9007199254740993.00000000", "0.00000001", "50000.00000000"})

	nullPrice, err := orderIntentDecimalBinds(OrderIntent{RequestedQtyDecimal: "1"})
	if err != nil {
		t.Fatalf("orderIntentDecimalBinds null price: %v", err)
	}
	if nullPrice[1] != nil {
		t.Fatalf("nullable price bind=%#v, want nil", nullPrice[1])
	}
}

func TestRecoveryOrderStateBindsExactDecimals(t *testing.T) {
	price := "0.00000001"
	values, err := recoveryOrderStateDecimalBinds(lifecycle.OrderState{
		OrigQty: 9007199254740992, OrigQtyDecimal: "9007199254740993.00000000",
		ExecutedQty: 9007199254740992, ExecutedQtyDecimal: "9007199254740993.00000000",
		RemainingQtyDecimal: "0", AvgPriceDecimal: "0.00000001", PriceDecimal: &price,
		CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertExactBindValues(t, values, []any{
		"9007199254740993.00000000", "9007199254740993.00000000", "0", "0.00000001", "0.00000001", "90071992.547409930000000000",
	})
}

func TestOrderRepositoryExecutionFactsBindAsExactStrings(t *testing.T) {
	price := "0.00000001"
	orderValues, err := orderDecimalBinds(Order{
		OrigQtyDecimal: "9007199254740993.00000000", ExecutedQtyDecimal: "9007199254740993.00000000",
		RemainingQtyDecimal: "0", AvgPriceDecimal: "0.00000001", PriceDecimal: &price,
		CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertExactBindValues(t, orderValues, []any{
		"9007199254740993.00000000", "9007199254740993.00000000", "0", "0.00000001", "0.00000001", "90071992.547409930000000000",
	})
	fillValues, err := orderFillDecimalBinds(OrderFill{
		QtyDecimal: "9007199254740993.00000000", FillPriceDecimal: "0.00000001",
		FeeDecimal: "0.00000001", QuoteQtyDecimal: "90071992.547409930000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertExactBindValues(t, fillValues, []any{
		"9007199254740993.00000000", "0.00000001", "0.00000001", "90071992.547409930000000000",
	})
}

func TestOrderRepositoryExecutionFactsScanLosslessly(t *testing.T) {
	order := Order{}
	if err := assignOrderDecimals(&order,
		"9007199254740993.00000000", "9007199254740993.00000000", "0", "0.00000001",
		sql.NullString{String: "0.00000001", Valid: true},
		sql.NullString{String: "90071992.547409930000000000", Valid: true},
	); err != nil {
		t.Fatal(err)
	}
	if order.OrigQtyDecimal != "9007199254740993.00000000" || order.PriceDecimal == nil || *order.PriceDecimal != "0.00000001" ||
		order.CumulativeQuoteQtyDecimal != "90071992.547409930000000000" {
		t.Fatalf("order = %#v", order)
	}
	fill := OrderFill{}
	if err := assignFillDecimals(&fill,
		"9007199254740993.00000000", "0.00000001", "0.00000001", "90071992.547409930000000000",
	); err != nil {
		t.Fatal(err)
	}
	if fill.QtyDecimal != "9007199254740993.00000000" || fill.QuoteQtyDecimal != "90071992.547409930000000000" {
		t.Fatalf("fill = %#v", fill)
	}
}

func assertExactBindValues(t *testing.T, got, want []any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("bind count=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if _, isFloat := got[i].(float64); isFloat {
			t.Fatalf("bind %d is float64: %#v", i, got[i])
		}
		if got[i] != want[i] {
			t.Fatalf("bind %d=%#v, want %#v", i, got[i], want[i])
		}
	}
}
