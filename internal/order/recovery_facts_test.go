package order

import (
	"strings"
	"testing"
	"time"
)

func TestValidateRecoveryCompletenessRejectsDuplicateTradeIdentity(t *testing.T) {
	expected := RecoveryExpectedFacts{ExchangeOrderID: "91", ClientOrderID: "coid-91", Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "1"}
	state := RecoveryOrderFacts{
		ExchangeOrderID: "91", ClientOrderID: "coid-91", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "100", CumulativeQuoteQtyDecimal: "100",
	}
	fills := []RecoveryFillFacts{
		{ExchangeTradeID: "7", ExchangeOrderID: "91", Symbol: "ETHUSDT", QtyDecimal: "0.4", FillPriceDecimal: "100", QuoteQtyDecimal: "40", FeeDecimal: "0", TradeTime: time.Unix(100, 0)},
		{ExchangeTradeID: "7", ExchangeOrderID: "91", Symbol: "ETHUSDT", QtyDecimal: "0.6", FillPriceDecimal: "100", QuoteQtyDecimal: "60", FeeDecimal: "0", TradeTime: time.Unix(101, 0)},
	}

	err := ValidateRecoveryCompleteness(expected, state, fills)
	if err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("error = %v, want duplicate trade identity rejection", err)
	}
}

func TestValidateRecoveryCompletenessRejectsExpectedIdentityStatusAndFillMismatch(t *testing.T) {
	expected := RecoveryExpectedFacts{ExchangeOrderID: "91", ClientOrderID: "coid-91", Symbol: "ETHUSDT", Side: "BUY", OrigQtyDecimal: "1"}
	validState := RecoveryOrderFacts{
		ExchangeOrderID: "91", ClientOrderID: "coid-91", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "1", ExecutedQtyDecimal: "1", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "100", CumulativeQuoteQtyDecimal: "100",
	}
	validFill := RecoveryFillFacts{
		ExchangeTradeID: "7", ExchangeOrderID: "91", Symbol: "ETHUSDT",
		QtyDecimal: "1", FillPriceDecimal: "100", QuoteQtyDecimal: "100", FeeDecimal: "0",
		TradeTime: time.Unix(100, 0).UTC(),
	}
	tests := []struct {
		name string
		edit func(*RecoveryOrderFacts, *RecoveryFillFacts)
	}{
		{name: "missing order id", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.ExchangeOrderID = "" }},
		{name: "mismatched order id", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.ExchangeOrderID = "92" }},
		{name: "missing client id", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.ClientOrderID = "" }},
		{name: "mismatched client id", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.ClientOrderID = "other" }},
		{name: "mismatched symbol", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.Symbol = "BTCUSDT" }},
		{name: "mismatched side", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.Side = "SELL" }},
		{name: "mismatched original quantity", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.OrigQtyDecimal = "2" }},
		{name: "missing status", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.Status = "" }},
		{name: "unsupported status", edit: func(state *RecoveryOrderFacts, _ *RecoveryFillFacts) { state.Status = "MYSTERY" }},
		{name: "mismatched fill order id", edit: func(_ *RecoveryOrderFacts, fill *RecoveryFillFacts) { fill.ExchangeOrderID = "92" }},
		{name: "mismatched fill symbol", edit: func(_ *RecoveryOrderFacts, fill *RecoveryFillFacts) { fill.Symbol = "BTCUSDT" }},
		{name: "missing fill time", edit: func(_ *RecoveryOrderFacts, fill *RecoveryFillFacts) { fill.TradeTime = time.Time{} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, fill := validState, validFill
			tt.edit(&state, &fill)
			if err := ValidateRecoveryCompleteness(expected, state, []RecoveryFillFacts{fill}); err == nil {
				t.Fatalf("state=%+v fill=%+v, want rejection", state, fill)
			}
		})
	}
}
