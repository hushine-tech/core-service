package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
)

type executionMarkRecoveryResolver struct{}

func (executionMarkRecoveryResolver) Resolve(context.Context, orderexecutor.RecoveryRequest, portfoliometa.Meta) (orderexecutor.OrderResult, error) {
	return orderexecutor.OrderResult{ExchangeOrderID: "1", Symbol: "BTCUSDT", Status: "NEW", OrigQtyDecimal: "1", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "1", AvgPriceDecimal: "0", CumulativeQuoteQtyDecimal: "0"}, nil
}

func TestFuturesRecoveryStartsExecutionMarkCollectionForSymbol(t *testing.T) {
	collectorCtx, cancel := context.WithCancel(context.Background())
	cancel()
	collector := newExecutionMarkCollector(collectorCtx, "ws://unused.invalid", nil, time.Now)
	reader := orderStateReader{exec: executionMarkRecoveryResolver{}, executionMarks: collector}
	if _, _, err := reader.QueryRecoverySnapshot(context.Background(), adapter.RecoverySnapshotRequest{Symbol: "BTCUSDT"}); err != nil {
		t.Fatal(err)
	}
	collector.mu.Lock()
	_, subscribed := collector.symbols["BTCUSDT"]
	collector.mu.Unlock()
	if !subscribed {
		t.Fatal("recovery did not begin public mark collection for BTCUSDT")
	}
}

func TestBinanceSpotOrderStateReaderQueriesOrderAndTrades(t *testing.T) {
	var orderPathHit bool
	var tradesPathHit bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v3/order":
			orderPathHit = true
			if r.URL.Query().Get("origClientOrderId") != "spot-client-1" {
				t.Fatalf("origClientOrderId = %q, want spot-client-1", r.URL.Query().Get("origClientOrderId"))
			}
			_, _ = w.Write([]byte(`{
				"symbol":"ETHUSDT",
				"orderId":2001,
				"clientOrderId":"spot-client-1",
				"price":"2500.00",
				"origQty":"0.2",
				"executedQty":"0.2",
				"cummulativeQuoteQty":"500.00",
				"status":"FILLED",
				"type":"LIMIT",
				"side":"BUY",
				"updateTime":1710000000000
			}`))
		case "/api/v3/myTrades":
			tradesPathHit = true
			if r.URL.Query().Get("orderId") != "2001" {
				t.Fatalf("orderId = %q, want 2001", r.URL.Query().Get("orderId"))
			}
			_, _ = w.Write([]byte(`[{
				"symbol":"ETHUSDT","id":3001,
				"orderId":2001,
				"price":"2500.00",
				"qty":"0.2",
				"quoteQty":"500.00",
				"commission":"0.25",
				"commissionAsset":"USDT",
				"time":1710000001000
			}]`))
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	reader := spotOrderStateReader{baseURL: srv.URL, httpClient: srv.Client()}
	state, err := reader.queryOrder(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol:        "ETHUSDT",
		ClientOrderID: "spot-client-1",
		Credential:    testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("QueryOrder() error = %v", err)
	}
	if !orderPathHit {
		t.Fatal("expected /api/v3/order to be queried")
	}
	if state.ExchangeOrderID != "2001" || state.ClientOrderID != "spot-client-1" || state.Status != "FILLED" {
		t.Fatalf("state = %+v, want parsed spot order state", state)
	}
	if state.ExecutedQtyDecimal != "0.2" || state.RemainingQtyDecimal != "0" || state.AvgPriceDecimal != "2500" {
		t.Fatalf("state quantities = %+v, want executed spot state", state)
	}
	if want := time.UnixMilli(1710000000000).UTC(); !state.UpdatedAt.Equal(want) {
		t.Fatalf("UpdatedAt = %s, want %s", state.UpdatedAt, want)
	}

	trades, err := reader.queryTrades(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol:          state.Symbol,
		ExchangeOrderID: state.ExchangeOrderID,
		Credential:      testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("QueryTrades() error = %v", err)
	}
	if !tradesPathHit {
		t.Fatal("expected /api/v3/myTrades to be queried")
	}
	if len(trades) != 1 || trades[0].ExchangeTradeID != "3001" || trades[0].FeeAsset != "USDT" {
		t.Fatalf("trades = %+v, want parsed spot trade", trades)
	}
	if trades[0].QtyDecimal != "0.2" || trades[0].FillPriceDecimal != "2500.00" || trades[0].FeeDecimal != "0.25" {
		t.Fatalf("trade values = %+v, want parsed spot trade values", trades[0])
	}
}

func TestBinanceSpotOrderStateReaderPreservesIndependentRawTradeQuote(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":3003,"orderId":2003,"price":"2500.00","qty":"0.2",` +
			`"quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT","time":1710000001000}]`))
	}))
	defer srv.Close()

	reader := spotOrderStateReader{baseURL: srv.URL, httpClient: srv.Client()}
	trades, err := reader.queryTrades(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol: "ETHUSDT", ExchangeOrderID: "2003", Credential: testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if len(trades) != 1 || trades[0].QuoteQtyDecimal != "499.99" {
		t.Fatalf("trades = %+v, want independent raw quoteQty", trades)
	}
}

func TestBinanceSpotOrderStateReaderRejectsIncompleteRawTradeFacts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		trade string
	}{
		{name: "missing quote quantity", trade: `{"symbol":"ETHUSDT","id":3004,"orderId":2004,"price":"2500","qty":"0.2","commission":"0.01","commissionAsset":"USDT"}`},
		{name: "malformed quote quantity", trade: `{"symbol":"ETHUSDT","id":3004,"orderId":2004,"price":"2500","qty":"0.2","quoteQty":"bad","commission":"0.01","commissionAsset":"USDT"}`},
		{name: "nonzero commission missing asset", trade: `{"symbol":"ETHUSDT","id":3004,"orderId":2004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01"}`},
		{name: "missing trade id", trade: `{"symbol":"ETHUSDT","orderId":2004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT"}`},
		{name: "missing order id", trade: `{"symbol":"ETHUSDT","id":3004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT","time":1710000001000}`},
		{name: "mismatched order id", trade: `{"symbol":"ETHUSDT","id":3004,"orderId":9999,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT","time":1710000001000}`},
		{name: "missing trade time", trade: `{"symbol":"ETHUSDT","id":3004,"orderId":2004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT"}`},
		{name: "nonpositive trade time", trade: `{"symbol":"ETHUSDT","id":3004,"orderId":2004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT","time":0}`},
		{name: "missing raw trade symbol", trade: `{"id":3004,"orderId":2004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT","time":1710000001000}`},
		{name: "mismatched raw trade symbol", trade: `{"symbol":"BTCUSDT","id":3004,"orderId":2004,"price":"2500","qty":"0.2","quoteQty":"499.99","commission":"0.01","commissionAsset":"USDT","time":1710000001000}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[` + tc.trade + `]`))
			}))
			defer srv.Close()
			reader := spotOrderStateReader{baseURL: srv.URL, httpClient: srv.Client()}
			if trades, err := reader.queryTrades(context.Background(), adapter.RecoverySnapshotRequest{
				Symbol: "ETHUSDT", ExchangeOrderID: "2004", Credential: testParsedCredential(),
			}); err == nil {
				t.Fatalf("trades = %+v, want incomplete raw fact rejection", trades)
			}
		})
	}
}

func TestBinanceSpotOrderStateReaderRejectsMissingOrMismatchedRawOrderIdentity(t *testing.T) {
	tests := []struct {
		name, response string
	}{
		{name: "missing order id", response: `{"symbol":"ETHUSDT","clientOrderId":"spot-client-4","side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","updateTime":1710000000000}`},
		{name: "mismatched order id", response: `{"symbol":"ETHUSDT","orderId":9999,"clientOrderId":"spot-client-4","side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","updateTime":1710000000000}`},
		{name: "missing client id", response: `{"symbol":"ETHUSDT","orderId":2004,"side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","updateTime":1710000000000}`},
		{name: "mismatched client id", response: `{"symbol":"ETHUSDT","orderId":2004,"clientOrderId":"other","side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","updateTime":1710000000000}`},
		{name: "missing symbol", response: `{"orderId":2004,"clientOrderId":"spot-client-4","side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","updateTime":1710000000000}`},
		{name: "mismatched symbol", response: `{"symbol":"BTCUSDT","orderId":2004,"clientOrderId":"spot-client-4","side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","updateTime":1710000000000}`},
		{name: "missing status", response: `{"symbol":"ETHUSDT","orderId":2004,"clientOrderId":"spot-client-4","side":"BUY","price":"0","origQty":"0.2","executedQty":"0","cummulativeQuoteQty":"0","updateTime":1710000000000}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tt.response))
			}))
			defer srv.Close()
			reader := spotOrderStateReader{baseURL: srv.URL, httpClient: srv.Client()}
			if state, err := reader.queryOrder(context.Background(), adapter.RecoverySnapshotRequest{
				Symbol: "ETHUSDT", ClientOrderID: "spot-client-4", ExchangeOrderID: "2004", Credential: testParsedCredential(),
			}); err == nil {
				t.Fatalf("state = %+v, want raw identity rejection", state)
			}
		})
	}
}

func TestBinanceSpotOrderStateReaderPreservesExactRecoveryFacts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v3/order":
			_, _ = w.Write([]byte(`{
				"symbol":"ETHUSDT","orderId":2002,"clientOrderId":"spot-exact-recovery",
				"price":"0.00000001","origQty":"9007199254740993.00000000",
				"executedQty":"9007199254740993.00000000",
				"cummulativeQuoteQty":"90071992.547409930000000000",
				"status":"FILLED","type":"LIMIT","side":"BUY","updateTime":1710000000000
			}`))
		case "/api/v3/myTrades":
			_, _ = w.Write([]byte(`[{
				"symbol":"ETHUSDT","id":3002,"orderId":2002,"price":"0.00000001",
				"qty":"9007199254740993.00000000","quoteQty":"90071992.547409930000000000",
				"commission":"0.00000001","commissionAsset":"BNB","time":1710000001000
			}]`))
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	reader := spotOrderStateReader{baseURL: srv.URL, httpClient: srv.Client()}
	state, err := reader.queryOrder(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol: "ETHUSDT", ClientOrderID: "spot-exact-recovery", Credential: testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("QueryOrder: %v", err)
	}
	if state.OrigQtyDecimal != "9007199254740993.00000000" ||
		state.ExecutedQtyDecimal != "9007199254740993.00000000" ||
		state.RemainingQtyDecimal != "0" || state.AvgPriceDecimal != "0.00000001" ||
		state.PriceDecimal == nil || *state.PriceDecimal != "0.00000001" ||
		state.CumulativeQuoteQtyDecimal != "90071992.547409930000000000" {
		t.Fatalf("exact state = %#v", state)
	}

	trades, err := reader.queryTrades(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol: "ETHUSDT", ExchangeOrderID: "2002", Credential: testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if len(trades) != 1 || trades[0].QtyDecimal != "9007199254740993.00000000" ||
		trades[0].FillPriceDecimal != "0.00000001" || trades[0].FeeDecimal != "0.00000001" ||
		trades[0].QuoteQtyDecimal != "90071992.547409930000000000" || trades[0].FeeAsset != "BNB" {
		t.Fatalf("exact trades = %#v", trades)
	}
}

func TestBinanceSpotOrderStateReaderAcceptsTradeIDZero(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v3/myTrades" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`[{
			"symbol":"ETHUSDT","id":0,"orderId":2001,"price":"2500.00","qty":"0.2","quoteQty":"500.00",
			"commission":"0.25","commissionAsset":"USDT","time":1710000001000
		}]`))
	}))
	defer srv.Close()

	reader := spotOrderStateReader{baseURL: srv.URL, httpClient: srv.Client()}
	trades, err := reader.queryTrades(context.Background(), adapter.RecoverySnapshotRequest{
		Symbol: "ETHUSDT", ExchangeOrderID: "2001", Credential: testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if len(trades) != 1 || trades[0].ExchangeTradeID != "0" {
		t.Fatalf("trades = %+v, want Binance's valid first trade ID 0", trades)
	}
}
