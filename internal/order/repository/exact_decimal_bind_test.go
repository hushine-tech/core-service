package repository

import (
	"database/sql"
	"testing"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestOrderRepositoryExactDecimalBind(t *testing.T) {
	price := "0.00000001"
	intentValues, err := orderIntentDecimalBinds(OrderIntent{
		RequestedQtyDecimal:   "9007199254740993.00000000",
		RequestedPriceDecimal: &price,
	})
	if err != nil {
		t.Fatalf("orderIntentDecimalBinds: %v", err)
	}
	assertExactBindValues(t, intentValues, []any{"9007199254740993.00000000", "0.00000001"})

	attemptValues, err := orderAttemptDecimalBinds(OrderAttempt{
		RequestedQtyDecimal:   "9007199254740993.00000000",
		RequestedPriceDecimal: &price,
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
		OrigQtyDecimal: "9007199254740993.00000000", ExecutedQtyDecimal: "9007199254740993.00000000",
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

func TestOrderRepositoryRejectsMissingExactQuoteFacts(t *testing.T) {
	if _, err := orderDecimalBinds(Order{
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "1", AvgPriceDecimal: "0",
	}); err == nil {
		t.Fatal("order bind accepted missing cumulative_quote_qty exact value")
	}
	if _, err := orderFillDecimalBinds(OrderFill{
		QtyDecimal: "1", FillPriceDecimal: "2500", FeeDecimal: "0",
	}); err == nil {
		t.Fatal("fill bind accepted missing quote_qty exact value")
	}
	var order Order
	if err := assignOrderDecimals(&order, "1", "0", "1", "0", sql.NullString{}, sql.NullString{}); err == nil {
		t.Fatal("order scan accepted missing cumulative_quote_qty exact value")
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
