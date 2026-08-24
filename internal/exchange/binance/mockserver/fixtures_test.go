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
