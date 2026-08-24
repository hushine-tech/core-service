package mockserver

import (
	"encoding/json"
	"testing"
)

func TestSpotExecutionReportPreservesOfficialExactExecutionFields(t *testing.T) {
	payload := SpotExecutionReport(BinanceOrderEvent{
		Symbol: "BTCUSDT", ExchangeOrderID: "1001", ExchangeTradeID: "9001",
		PriceDecimal:   "0",
		OrigQtyDecimal: "9007199254740993.00000000", LastFilledQtyDecimal: "9007199254740993.00000000",
		LastFilledPriceDecimal: "0.00000001", LastQuoteQtyDecimal: "90071992.547409930000000000",
		AccumulatedFilledQtyDecimal: "9007199254740993.00000000", CumulativeQuoteQtyDecimal: "90071992.547409930000000000",
		FeeDecimal: "0.00000001", FeeAsset: "BNB",
	})
	var got map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"q": "9007199254740993.00000000", "l": "9007199254740993.00000000", "L": "0.00000001",
		"Y": "90071992.547409930000000000", "z": "9007199254740993.00000000",
		"Z": "90071992.547409930000000000", "n": "0.00000001", "N": "BNB",
	}
	for key, expected := range want {
		if got[key] != expected {
			t.Fatalf("%s=%#v, want %q; payload=%s", key, got[key], expected, payload)
		}
	}
}

func TestFuturesOrderTradeUpdateUsesOfficialDecimalFieldsWithoutSpotQuoteTags(t *testing.T) {
	payload := FuturesOrderTradeUpdate(BinanceOrderEvent{
		Symbol: "ETHUSDT", ExchangeOrderID: "1002", ExchangeTradeID: "9002",
		PriceDecimal: "3000.00", AveragePriceDecimal: "2999.95", OrigQtyDecimal: "1",
		LastFilledQtyDecimal: "0.2", LastFilledPriceDecimal: "3000.00",
		AccumulatedFilledQtyDecimal: "0.2", FeeDecimal: "0.08", FeeAsset: "USDT",
	})
	var envelope struct {
		Order map[string]any `json:"o"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		t.Fatal(err)
	}
	if _, ok := envelope.Order["Y"]; ok {
		t.Fatalf("Futures payload invented Spot Y: %s", payload)
	}
	if _, ok := envelope.Order["Z"]; ok {
		t.Fatalf("Futures payload invented Spot Z: %s", payload)
	}
	for key, want := range map[string]string{
		"q": "1", "p": "3000.00", "ap": "2999.95", "l": "0.2", "z": "0.2", "L": "3000.00", "n": "0.08", "N": "USDT",
	} {
		if got := envelope.Order[key]; got != want {
			t.Fatalf("%s=%#v, want %q; payload=%s", key, got, want, payload)
		}
	}
}
