package mockserver

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSpotWebSocketAPISubscriptionUsesOfficialEnvelope(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/ws-api/v3", http.Header{})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.WriteJSON(map[string]any{
		"id": "request-1", "method": "userDataStream.subscribe.signature",
		"params": map[string]any{
			"apiKey": "key", "timestamp": 1700000000000, "recvWindow": 5000, "signature": "signature",
		},
	}); err != nil {
		t.Fatal(err)
	}
	_, acknowledgement, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	var ack struct {
		ID     string `json:"id"`
		Status int    `json:"status"`
		Result struct {
			SubscriptionID int64 `json:"subscriptionId"`
		} `json:"result"`
	}
	if err := json.Unmarshal(acknowledgement, &ack); err != nil {
		t.Fatal(err)
	}
	if ack.ID != "request-1" || ack.Status != 200 || ack.Result.SubscriptionID <= 0 {
		t.Fatalf("acknowledgement = %s", acknowledgement)
	}

	mock.EmitSpotOrderEvent(BinanceOrderEvent{
		Symbol: "BTCUSDT", ClientOrderID: "cid-1", ExchangeOrderID: "1001", ExchangeTradeID: "9001",
		Side: "BUY", OrderType: "LIMIT", TimeInForce: "GTC", ExecutionType: "TRADE", OrderStatus: "PARTIALLY_FILLED",
		OrigQtyDecimal: "1", PriceDecimal: "50000", LastFilledQtyDecimal: "0.2",
		LastFilledPriceDecimal: "50000", LastQuoteQtyDecimal: "10000",
		AccumulatedFilledQtyDecimal: "0.2", CumulativeQuoteQtyDecimal: "10000",
		FeeDecimal: "0.00001", FeeAsset: "BNB", EventTime: time.UnixMilli(1700000000001).UTC(),
	})
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	_, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		SubscriptionID int64           `json:"subscriptionId"`
		Event          json.RawMessage `json:"event"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.SubscriptionID != ack.Result.SubscriptionID || !strings.Contains(string(envelope.Event), `"e":"executionReport"`) {
		t.Fatalf("event envelope = %s", payload)
	}
}
