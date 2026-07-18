package repository

import "testing"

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
