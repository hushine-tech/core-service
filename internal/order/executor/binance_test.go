package executor

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/golang-lib/middleware/httpclient"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

type noopExtAPILogger struct{}

func (noopExtAPILogger) ExtAPI(context.Context, elog.ExtAPILogEntry) {}

type captureBinanceLogger struct {
	elog.Logger
	mu      sync.Mutex
	entries []elog.ExtAPILogEntry
}

func (l *captureBinanceLogger) ExtAPI(_ context.Context, entry elog.ExtAPILogEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

func (l *captureBinanceLogger) snapshot() []elog.ExtAPILogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]elog.ExtAPILogEntry(nil), l.entries...)
}

func TestBinanceSignedRESTExtAPILogOmitsCredentialMaterial(t *testing.T) {
	const apiKey = "SENTINEL-BINANCE-API-KEY"
	const apiSecret = "SENTINEL-BINANCE-API-SECRET"
	var signaturesMu sync.Mutex
	var signatures []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var values url.Values
		if r.Method == http.MethodPost {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read signed body: %v", err)
			}
			values, err = url.ParseQuery(string(body))
			if err != nil {
				t.Fatalf("parse signed body: %v", err)
			}
		} else {
			values = r.URL.Query()
		}
		signaturesMu.Lock()
		signatures = append(signatures, values.Get("signature"))
		signaturesMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/fapi/v1/order":
			_, _ = fmt.Fprintf(w, `{"orderId":91,"clientOrderId":"coid-91","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0","status":"NEW","echoApiKey":%q,"echoSignature":%q}`, apiKey, values.Get("signature"))
		case r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/order":
			_, _ = w.Write([]byte(`{"orderId":91,"clientOrderId":"coid-91","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2399.96","price":"0","executedQty":"0.5","cumQuote":"1199.98","status":"FILLED"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades":
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":9101,"orderId":91,"price":"2400","qty":"0.5","quoteQty":"1199.98","commission":"0.08","commissionAsset":"USDT","time":1700000000101}]`))
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	capture := &captureBinanceLogger{}
	exec := NewBinanceExecutorWithBaseURL(srv.URL, capture, "binance_signed_test")
	meta := portfoliometa.Meta{APIKey: apiKey, APISecret: apiSecret, PositionMode: "one_way"}
	if _, err := exec.Execute(context.Background(), OrderRequest{
		Symbol: "ETHUSDT", Side: "BUY", QtyDecimal: "0.5", MarkPriceDecimal: "2400", ClientOrderID: "coid-91",
	}, meta); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if _, err := exec.Resolve(context.Background(), RecoveryRequest{
		PortfolioID: 13, Symbol: "ETHUSDT", ExchangeOrderID: "91", ClientOrderID: "coid-91",
	}, meta); err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	entries := capture.snapshot()
	if len(entries) != 3 {
		t.Fatalf("ext_api entries = %d, want POST order + GET order + GET trades", len(entries))
	}
	signaturesMu.Lock()
	wantAbsent := append([]string{apiKey, apiSecret}, signatures...)
	signaturesMu.Unlock()
	for index, entry := range entries {
		serialized := fmt.Sprintf("%+v", entry)
		for _, secret := range wantAbsent {
			if secret != "" && strings.Contains(serialized, secret) {
				t.Fatalf("entry[%d] leaked credential material %q: %+v", index, secret, entry)
			}
		}
		if strings.Contains(entry.FullURL, "?") || len(entry.RequestHeader) != 0 || len(entry.RequestParams) != 0 || entry.RequestBody != "" {
			t.Fatalf("entry[%d] retained signed request material: %+v", index, entry)
		}
	}
}

func TestBinanceExecutor_OneWayBuyPassesThrough(t *testing.T) {
	t.Parallel()

	var got url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":11,"orderId":1,"price":"2500","qty":"1.065","quoteQty":"2662.5","commission":"0.1","commissionAsset":"USDT","time":1700000000011}]`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		got, err = url.ParseQuery(string(body))
		if err != nil {
			t.Fatalf("parse query: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId":1,"clientOrderId":"generated-1","symbol":"ETHUSDT","side":"BUY","origQty":"1.065","avgPrice":"2500","price":"0","executedQty":"1.065","cumQuote":"2662.5","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:    srv.URL,
		httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "1.065",
		MarkPriceDecimal: "2500",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.Status != "FILLED" {
		t.Fatalf("status = %q, want FILLED (error=%s)", res.Status, res.ErrorMessage)
	}
	if res.Side != "BUY" {
		t.Fatalf("result side = %q, want BUY", res.Side)
	}
	if len(res.Fills) != 1 {
		t.Fatalf("fills = %d, want 1", len(res.Fills))
	}
	if res.Fills[0].ExchangeTradeID != "11" || res.Fills[0].FeeDecimal != "0.1" || res.Fills[0].FeeMissing {
		t.Fatalf("fill fee backfill = %+v, want trade_id=11 fee=0.1 confirmed", res.Fills[0])
	}
	if got.Get("side") != "BUY" {
		t.Fatalf("side = %q, want BUY", got.Get("side"))
	}
	if got.Get("newOrderRespType") != "RESULT" {
		t.Fatalf("newOrderRespType = %q, want RESULT", got.Get("newOrderRespType"))
	}
	if got.Get("positionSide") != "" {
		t.Fatalf("positionSide = %q, want empty", got.Get("positionSide"))
	}
}

func TestBinanceExecutor_OneWaySellPassesThrough(t *testing.T) {
	t.Parallel()

	var got url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":12,"orderId":2,"price":"2400","qty":"0.5","quoteQty":"1200","commission":"0.05","commissionAsset":"USDT","time":1700000000012}]`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		got, err = url.ParseQuery(string(body))
		if err != nil {
			t.Fatalf("parse query: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId":2,"clientOrderId":"generated-2","symbol":"ETHUSDT","side":"SELL","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","cumQuote":"1200","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:    srv.URL,
		httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "SELL",
		QtyDecimal:       "0.5",
		MarkPriceDecimal: "2400",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.Status != "FILLED" {
		t.Fatalf("status = %q, want FILLED (error=%s)", res.Status, res.ErrorMessage)
	}
	if res.Side != "SELL" {
		t.Fatalf("result side = %q, want SELL", res.Side)
	}
	if got.Get("side") != "SELL" {
		t.Fatalf("side = %q, want SELL", got.Get("side"))
	}
}

func TestBinanceExecutor_OneWayRejectsDirectionSide(t *testing.T) {
	t.Parallel()

	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:    srv.URL,
		httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "LONG",
		QtyDecimal:       "1",
		MarkPriceDecimal: "2500",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.Status != "FAILED" {
		t.Fatalf("status = %q, want FAILED", res.Status)
	}
	if res.ErrorMessage == "" {
		t.Fatal("expected error message for rejected direction side")
	}
	if hit {
		t.Fatal("unexpected outbound HTTP request for rejected direction side")
	}
}

func TestBinanceFuturesPostOnlyMapsToGTX(t *testing.T) {
	t.Parallel()

	price := "2500"
	got := executeAndCaptureBinanceOrderParams(t, OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		TimeInForce:      "GTC",
		PostOnly:         true,
		QtyDecimal:       "1",
		PriceDecimal:     &price,
		MarkPriceDecimal: "2500",
	})

	if got.Get("type") != "LIMIT" {
		t.Fatalf("type = %q, want LIMIT", got.Get("type"))
	}
	if got.Get("timeInForce") != "GTX" {
		t.Fatalf("timeInForce = %q, want GTX", got.Get("timeInForce"))
	}
	if got.Get("price") != "2500" {
		t.Fatalf("price = %q, want 2500", got.Get("price"))
	}
}

func TestBinanceFuturesPostOnlyReturnsExchangeGTX(t *testing.T) {
	price := "2500"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId":9,"clientOrderId":"post-only-9","symbol":"ETHUSDT","side":"BUY","positionSide":"BOTH","type":"LIMIT","timeInForce":"GTX","origQty":"1","avgPrice":"0","price":"2500","executedQty":"0","cumQuote":"0","status":"NEW"}`))
	}))
	defer srv.Close()
	exec := &BinanceExecutor{
		baseURL:    srv.URL,
		httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
	}
	result, err := exec.Execute(context.Background(), OrderRequest{
		Symbol: "ETHUSDT", Side: "BUY", OrderType: "LIMIT", TimeInForce: "GTC", PostOnly: true,
		QtyDecimal: "1", PriceDecimal: &price, ClientOrderID: "post-only-9",
	}, portfoliometa.Meta{APIKey: "key", APISecret: "secret", PositionMode: "one_way"})
	if err != nil {
		t.Fatal(err)
	}
	if result.OrderType != "LIMIT" || result.TimeInForce != "GTX" {
		t.Fatalf("exchange order contract = %s/%s, want LIMIT/GTX", result.OrderType, result.TimeInForce)
	}
}

func TestBinanceFuturesGTDIncludesGoodTillDate(t *testing.T) {
	t.Parallel()

	price := "2500"
	gtd := time.Now().Add(20 * time.Minute).UTC()
	got := executeAndCaptureBinanceOrderParams(t, OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		TimeInForce:      "GTD",
		GoodTillDate:     &gtd,
		QtyDecimal:       "1",
		PriceDecimal:     &price,
		MarkPriceDecimal: "2500",
	})

	if got.Get("timeInForce") != "GTD" {
		t.Fatalf("timeInForce = %q, want GTD", got.Get("timeInForce"))
	}
	wantGTD := strconv.FormatInt(gtd.UnixMilli(), 10)
	if got.Get("goodTillDate") != wantGTD {
		t.Fatalf("goodTillDate = %q, want unix milliseconds %s", got.Get("goodTillDate"), wantGTD)
	}
}

func TestBinanceFuturesReduceOnlyParam(t *testing.T) {
	t.Parallel()

	got := executeAndCaptureBinanceOrderParams(t, OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "SELL",
		OrderType:        "MARKET",
		ReduceOnly:       true,
		QtyDecimal:       "1",
		MarkPriceDecimal: "2500",
	})

	if got.Get("type") != "MARKET" {
		t.Fatalf("type = %q, want MARKET", got.Get("type"))
	}
	if got.Get("reduceOnly") != "true" {
		t.Fatalf("reduceOnly = %q, want true", got.Get("reduceOnly"))
	}
	if got.Get("timeInForce") != "" || got.Get("price") != "" {
		t.Fatalf("market params timeInForce=%q price=%q, want both empty", got.Get("timeInForce"), got.Get("price"))
	}
}

func TestBinanceExecutor_UnsupportedOrderCombinationsFailBeforeHTTP(t *testing.T) {
	price := "2500"
	gtd := time.Unix(1893456000, 0).UTC()
	cases := []struct {
		name    string
		req     OrderRequest
		wantMsg string
	}{
		{
			name: "market price",
			req: OrderRequest{
				Symbol:       "ETHUSDT",
				Side:         "BUY",
				OrderType:    "MARKET",
				QtyDecimal:   "1",
				PriceDecimal: &price,
			},
			wantMsg: "market order must not set price",
		},
		{
			name: "market post-only",
			req: OrderRequest{
				Symbol:     "ETHUSDT",
				Side:       "BUY",
				OrderType:  "MARKET",
				PostOnly:   true,
				QtyDecimal: "1",
			},
			wantMsg: "market order must not set post_only",
		},
		{
			name: "market time-in-force",
			req: OrderRequest{
				Symbol:      "ETHUSDT",
				Side:        "BUY",
				OrderType:   "MARKET",
				TimeInForce: "GTC",
				QtyDecimal:  "1",
			},
			wantMsg: "market order must not set time_in_force",
		},
		{
			name: "market good-till-date",
			req: OrderRequest{
				Symbol:       "ETHUSDT",
				Side:         "BUY",
				OrderType:    "MARKET",
				GoodTillDate: &gtd,
				QtyDecimal:   "1",
			},
			wantMsg: "market order must not set good_till_date",
		},
		{
			name: "ioc post-only",
			req: OrderRequest{
				Symbol:       "ETHUSDT",
				Side:         "BUY",
				OrderType:    "LIMIT",
				TimeInForce:  "IOC",
				PostOnly:     true,
				QtyDecimal:   "1",
				PriceDecimal: &price,
			},
			wantMsg: "post_only cannot be combined with time_in_force=IOC",
		},
		{
			name: "gtd too near",
			req: OrderRequest{
				Symbol:       "ETHUSDT",
				Side:         "BUY",
				OrderType:    "LIMIT",
				TimeInForce:  "GTD",
				GoodTillDate: ptrTime(time.Now().Add(599 * time.Second)),
				QtyDecimal:   "1",
				PriceDecimal: &price,
			},
			wantMsg: "good_till_date must be at least 600s in the future",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hit := false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hit = true
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`))
			}))
			defer srv.Close()

			exec := &BinanceExecutor{
				baseURL:    srv.URL,
				httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
			}
			res, err := exec.Execute(context.Background(), tc.req, portfoliometa.Meta{
				APIKey:       "key",
				APISecret:    "secret",
				PositionMode: "one_way",
			})
			if err != nil {
				t.Fatalf("Execute returned error: %v", err)
			}
			if res.Status != "FAILED" {
				t.Fatalf("status = %q, want FAILED", res.Status)
			}
			if !strings.Contains(res.ErrorMessage, tc.wantMsg) {
				t.Fatalf("error = %q, want to contain %q", res.ErrorMessage, tc.wantMsg)
			}
			if hit {
				t.Fatal("unexpected outbound HTTP request for unsupported order contract")
			}
		})
	}
}

func executeAndCaptureBinanceOrderParams(t *testing.T, req OrderRequest) url.Values {
	t.Helper()

	var got url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/order" {
			t.Fatalf("path = %q, want /fapi/v1/order", r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		got, err = url.ParseQuery(string(body))
		if err != nil {
			t.Fatalf("parse query: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId":9,"clientOrderId":"generated-9","symbol":"ETHUSDT","side":"BUY","origQty":"1","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0","status":"NEW"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:    srv.URL,
		httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
	}
	res, err := exec.Execute(context.Background(), req, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.Status == "FAILED" {
		t.Fatalf("status = FAILED: %s", res.ErrorMessage)
	}
	return got
}

func ptrTime(t time.Time) *time.Time {
	return &t
}

func TestBinanceExecutor_ConfirmedFillMissingTradeFeeIsObservable(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(`{"orderId":3,"clientOrderId":"generated-3","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","cumQuote":"1200","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:             srv.URL,
		httpClient:          httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
		tradeLookupAttempts: 2,
		tradeLookupDelay:    0,
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "0.5",
		MarkPriceDecimal: "2400",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.Status != "FILLED" {
		t.Fatalf("status = %q, want FILLED", res.Status)
	}
	if res.ErrorMessage == "" {
		t.Fatal("expected missing fee message to be observable on order result")
	}
	if !res.FillPending {
		t.Fatalf("fill_pending = false, want true")
	}
	if len(res.Fills) != 0 {
		t.Fatalf("fills = %d, want no settleable fallback fill", len(res.Fills))
	}
}

func TestBinanceExecutor_PartialTradeBackfillStaysFillPending(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades" {
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":31,"orderId":3,"price":"2400","qty":"0.2","quoteQty":"480","commission":"0.0192","commissionAsset":"USDT","time":1700000000031}]`))
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(`{"orderId":3,"clientOrderId":"generated-3","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","cumQuote":"1200","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:             srv.URL,
		httpClient:          httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
		tradeLookupAttempts: 2,
		tradeLookupDelay:    0,
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "0.5",
		MarkPriceDecimal: "2400",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if !res.FillPending {
		t.Fatalf("fill_pending = false, want true")
	}
	if len(res.Fills) != 0 {
		t.Fatalf("fills = %d, want no settleable partial fill while details incomplete", len(res.Fills))
	}
}

func TestBinanceExecutor_TradeLookupRetryEventuallySucceeds(t *testing.T) {
	t.Parallel()

	var tradeCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades" {
			if tradeCalls.Add(1) == 1 {
				_, _ = w.Write([]byte(`[]`))
				return
			}
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":41,"orderId":4,"price":"2400","qty":"0.5","quoteQty":"1200","commission":"0.08","commissionAsset":"USDT","time":1700000000041}]`))
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(`{"orderId":4,"clientOrderId":"generated-4","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","cumQuote":"1200","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:             srv.URL,
		httpClient:          httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
		tradeLookupAttempts: 2,
		tradeLookupDelay:    0,
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		QtyDecimal:       "0.5",
		MarkPriceDecimal: "2400",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.FillPending {
		t.Fatalf("fill_pending = true, want false")
	}
	if got := tradeCalls.Load(); got != 2 {
		t.Fatalf("userTrades calls = %d, want 2", got)
	}
	if len(res.Fills) != 1 || res.Fills[0].ExchangeTradeID != "41" || res.Fills[0].FeeDecimal != "0.08" {
		t.Fatalf("fills = %+v, want confirmed retried fill", res.Fills)
	}
}

func TestBinanceExecutor_ResolveUsesTradeLookupRetry(t *testing.T) {
	t.Parallel()

	var tradeCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/userTrades" {
			if tradeCalls.Add(1) == 1 {
				_, _ = w.Write([]byte(`[]`))
				return
			}
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":51,"orderId":5,"price":"2400","qty":"0.5","quoteQty":"1200","commission":"0.08","commissionAsset":"USDT","time":1700000000051}]`))
			return
		}
		_, _ = w.Write([]byte(`{"orderId":5,"clientOrderId":"coid-5","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","cumQuote":"1200","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:             srv.URL,
		httpClient:          httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
		tradeLookupAttempts: 2,
		tradeLookupDelay:    0,
	}

	res, err := exec.Resolve(context.Background(), RecoveryRequest{
		PortfolioID:   13,
		Symbol:        "ETHUSDT",
		ClientOrderID: "coid-5",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "one_way",
	})
	if err != nil {
		t.Fatalf("Resolve returned error: %v", err)
	}
	if res.FillPending {
		t.Fatalf("fill_pending = true, want false")
	}
	if got := tradeCalls.Load(); got != 2 {
		t.Fatalf("userTrades calls = %d, want 2", got)
	}
	if len(res.Fills) != 1 || res.Fills[0].ExchangeTradeID != "51" {
		t.Fatalf("fills = %+v, want confirmed retried fill", res.Fills)
	}
}

func TestBinanceExecutor_HedgeModeRequiresExplicitPositionSide(t *testing.T) {
	t.Parallel()

	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	exec := &BinanceExecutor{
		baseURL:    srv.URL,
		httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
	}

	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		PositionSide:     0,
		QtyDecimal:       "1",
		MarkPriceDecimal: "2500",
	}, portfoliometa.Meta{
		APIKey:       "key",
		APISecret:    "secret",
		PositionMode: "hedge",
	})
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if res.Status != "FAILED" {
		t.Fatalf("status = %q, want FAILED", res.Status)
	}
	if res.ErrorMessage == "" {
		t.Fatal("expected error message for missing hedge position side")
	}
	if hit {
		t.Fatal("unexpected outbound HTTP request for hedge-mode order")
	}
}

func TestBinanceExecutor_HedgeModeUsesExplicitPositionSide(t *testing.T) {
	tests := []struct {
		name         string
		marginMode   string
		side         string
		positionSide portfoliov1.FuturesPositionSide
		wantSide     string
		wantPosition string
	}{
		{name: "cross long buy", marginMode: "cross", side: "BUY", positionSide: 1, wantSide: "BUY", wantPosition: "LONG"},
		{name: "cross long sell", marginMode: "cross", side: "SELL", positionSide: 1, wantSide: "SELL", wantPosition: "LONG"},
		{name: "isolated short sell", marginMode: "isolated", side: "SELL", positionSide: 2, wantSide: "SELL", wantPosition: "SHORT"},
		{name: "isolated short buy", marginMode: "isolated", side: "BUY", positionSide: 2, wantSide: "BUY", wantPosition: "SHORT"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got url.Values
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/fapi/v1/userTrades" {
					_, _ = w.Write([]byte(`[]`))
					return
				}
				if err := r.ParseForm(); err != nil {
					t.Errorf("ParseForm: %v", err)
				}
				got = r.Form
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"orderId":8,"clientOrderId":"hedge-8","symbol":"ETHUSDT","side":"BUY","origQty":"1","avgPrice":"2500","price":"0","executedQty":"1","cumQuote":"2500","status":"FILLED"}`))
			}))
			defer srv.Close()

			res, err := testFuturesExecutor(srv).Execute(context.Background(), OrderRequest{
				Symbol: "ETHUSDT", Side: tc.side, PositionSide: tc.positionSide, QtyDecimal: "1", MarkPriceDecimal: "2500",
			}, portfoliometa.Meta{
				APIKey: "key", APISecret: "secret", PositionMode: "hedge", MarginMode: tc.marginMode,
			})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Status != "FILLED" {
				t.Fatalf("result = %+v, want FILLED", res)
			}
			if got.Get("side") != tc.wantSide || got.Get("positionSide") != tc.wantPosition {
				t.Fatalf("outbound side/positionSide = %q/%q, want %q/%q", got.Get("side"), got.Get("positionSide"), tc.wantSide, tc.wantPosition)
			}
			if got.Has("reduceOnly") {
				t.Fatalf("hedge request unexpectedly sent reduceOnly: %v", got)
			}
		})
	}
}

func TestBinanceExecutor_RejectsReduceOnlyInHedgeMode(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	res, err := testFuturesExecutor(srv).Execute(context.Background(), OrderRequest{
		Symbol: "ETHUSDT", Side: "SELL", PositionSide: 1, ReduceOnly: true, QtyDecimal: "1", MarkPriceDecimal: "2500",
	}, portfoliometa.Meta{APIKey: "key", APISecret: "secret", PositionMode: "hedge"})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Status != "FAILED" || res.ErrorMessage == "" {
		t.Fatalf("result = %+v, want fail-closed hedge reduceOnly rejection", res)
	}
	if hit {
		t.Fatal("unexpected outbound request for hedge reduceOnly order")
	}
}

func TestBinanceExecutor_OneWayModeRejectsDirectionalPositionSide(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	res, err := testFuturesExecutor(srv).Execute(context.Background(), OrderRequest{
		Symbol: "ETHUSDT", Side: "BUY", PositionSide: 1, QtyDecimal: "1", MarkPriceDecimal: "2500",
	}, testFuturesMeta())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Status != "FAILED" || res.ErrorMessage == "" {
		t.Fatalf("result = %+v, want fail-closed one-way position-side rejection", res)
	}
	if hit {
		t.Fatal("unexpected outbound request for invalid one-way position side")
	}
}

func TestBinanceExecutor_NewOrderWithoutCumQuoteStaysFillPendingWithoutDerivedQuote(t *testing.T) {
	var tradeCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/fapi/v1/userTrades" {
			tradeCalls.Add(1)
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":61,"orderId":6,"price":"2400","qty":"0.5","quoteQty":"1199.99","commission":"0.08","commissionAsset":"USDT"}]`))
			return
		}
		_, _ = w.Write([]byte(`{"orderId":6,"clientOrderId":"coid-6","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","status":"FILLED"}`))
	}))
	defer srv.Close()

	exec := testFuturesExecutor(srv)
	res, err := exec.Execute(context.Background(), OrderRequest{
		Symbol: "ETHUSDT", Side: "BUY", QtyDecimal: "0.5", MarkPriceDecimal: "2400", ClientOrderID: "coid-6",
	}, testFuturesMeta())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.ExchangeOrderID != "6" || res.Status != "FILLED" || !res.FillPending {
		t.Fatalf("result identity/status = %+v, want FILLED identity with recovery pending", res)
	}
	if res.CumulativeQuoteQtyDecimal != "" || len(res.Fills) != 0 {
		t.Fatalf("new-order response fabricated settlement facts: %+v", res)
	}
	if got := tradeCalls.Load(); got != 0 {
		t.Fatalf("userTrades calls before authoritative order cumQuote = %d, want 0", got)
	}
}

func TestBinanceExecutor_NewOrderWithoutAveragePricePreservesAcceptedIdentityForRecovery(t *testing.T) {
	for _, averagePrice := range []string{"", "   "} {
		t.Run(fmt.Sprintf("average_price_%q", averagePrice), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/fapi/v1/order" {
					t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"orderId":16774230252,"clientOrderId":"coid-empty-average","symbol":"ETHUSDT","side":"SELL","positionSide":"BOTH","type":"MARKET","origQty":"0.200","avgPrice":%q,"price":"0","executedQty":"0.200","cumQuote":"497.95640","status":"FILLED"}`, averagePrice)
			}))
			defer srv.Close()

			res, err := testFuturesExecutor(srv).Execute(context.Background(), OrderRequest{
				Symbol: "ETHUSDT", Side: "SELL", QtyDecimal: "0.200", MarkPriceDecimal: "2488.8", ClientOrderID: "coid-empty-average",
			}, testFuturesMeta())
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Status != "FILLED" || res.ExchangeOrderID != "16774230252" || res.ClientOrderID != "coid-empty-average" {
				t.Fatalf("accepted identity/status lost: %+v", res)
			}
			if !res.FillPending || res.ErrorMessage == "" {
				t.Fatalf("result = %+v, want authoritative recovery pending", res)
			}
			if res.AvgPriceDecimal != "" || res.CumulativeQuoteQtyDecimal != "497.95640" || len(res.Fills) != 0 {
				t.Fatalf("missing exchange settlement facts were invented: %+v", res)
			}
		})
	}
}

func TestBinanceExecutor_NewOrderWithMalformedAveragePriceFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId":99,"clientOrderId":"coid-bad-average","symbol":"ETHUSDT","side":"SELL","type":"MARKET","origQty":"0.200","avgPrice":"bad","price":"0","executedQty":"0.200","cumQuote":"497.95640","status":"FILLED"}`))
	}))
	defer srv.Close()

	res, err := testFuturesExecutor(srv).Execute(context.Background(), OrderRequest{
		Symbol: "ETHUSDT", Side: "SELL", QtyDecimal: "0.200", MarkPriceDecimal: "2488.8", ClientOrderID: "coid-bad-average",
	}, testFuturesMeta())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Status != "FAILED" || !strings.Contains(res.ErrorMessage, "invalid average price") {
		t.Fatalf("result = %+v, want malformed average price to fail closed", res)
	}
}

func TestBinanceExecutor_ResolvePreservesRawFuturesQuoteAndCommissionAsset(t *testing.T) {
	wantTradeTime := time.UnixMilli(1700000000123).UTC()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/order":
			_, _ = w.Write([]byte(`{"orderId":7,"clientOrderId":"coid-7","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2399.96","price":"0","executedQty":"0.5","cumQuote":"1199.98","status":"FILLED"}`))
		case "/fapi/v1/userTrades":
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","id":71,"orderId":7,"price":"2400","qty":"0.5","quoteQty":"1199.98","commission":"0.08","commissionAsset":"USDT","time":1700000000123}]`))
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	res, err := testFuturesExecutor(srv).Resolve(context.Background(), RecoveryRequest{
		PortfolioID: 13, Symbol: "ETHUSDT", ClientOrderID: "coid-7",
	}, testFuturesMeta())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.FillPending || res.CumulativeQuoteQtyDecimal != "1199.98" {
		t.Fatalf("raw order quote result = %+v", res)
	}
	if len(res.Fills) != 1 || res.Fills[0].QuoteQtyDecimal != "1199.98" || res.Fills[0].FeeAsset != "USDT" {
		t.Fatalf("raw trade facts = %+v", res.Fills)
	}
	if !res.Fills[0].TradeTime.Equal(wantTradeTime) {
		t.Fatalf("trade_time = %s, want raw exchange time %s", res.Fills[0].TradeTime, wantTradeTime)
	}
}

func TestBinanceExecutorResolveDoesNotInventMissingOrderIdentityOrStatus(t *testing.T) {
	tests := []struct {
		name, response string
		assertMissing  func(OrderResult) bool
	}{
		{name: "order id", response: `{"clientOrderId":"coid-9","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0","status":"NEW"}`, assertMissing: func(got OrderResult) bool { return got.ExchangeOrderID == "" }},
		{name: "client order id", response: `{"orderId":9,"symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0","status":"NEW"}`, assertMissing: func(got OrderResult) bool { return got.ClientOrderID == "" }},
		{name: "symbol", response: `{"orderId":9,"clientOrderId":"coid-9","side":"BUY","origQty":"0.5","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0","status":"NEW"}`, assertMissing: func(got OrderResult) bool { return got.Symbol == "" }},
		{name: "side", response: `{"orderId":9,"clientOrderId":"coid-9","symbol":"ETHUSDT","origQty":"0.5","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0","status":"NEW"}`, assertMissing: func(got OrderResult) bool { return got.Side == "" }},
		{name: "status", response: `{"orderId":9,"clientOrderId":"coid-9","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"0","price":"0","executedQty":"0","cumQuote":"0"}`, assertMissing: func(got OrderResult) bool { return got.Status == "" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tt.response))
			}))
			defer srv.Close()
			got, err := testFuturesExecutor(srv).Resolve(context.Background(), RecoveryRequest{
				PortfolioID: 13, Symbol: "ETHUSDT", ClientOrderID: "coid-9", ExchangeOrderID: "9",
			}, testFuturesMeta())
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if !tt.assertMissing(got) || !got.FillPending {
				t.Fatalf("result = %+v, want missing raw %s and pending recovery", got, tt.name)
			}
		})
	}
}

func TestBinanceExecutor_ResolveKeepsIncompleteFuturesTradeFactsPending(t *testing.T) {
	for _, tc := range []struct {
		name  string
		trade string
	}{
		{name: "missing quote quantity", trade: `{"symbol":"ETHUSDT","id":81,"orderId":8,"price":"2400","qty":"0.5","commission":"0.08","commissionAsset":"USDT"}`},
		{name: "malformed quote quantity", trade: `{"symbol":"ETHUSDT","id":81,"orderId":8,"price":"2400","qty":"0.5","quoteQty":"bad","commission":"0.08","commissionAsset":"USDT"}`},
		{name: "nonzero commission missing asset", trade: `{"symbol":"ETHUSDT","id":81,"orderId":8,"price":"2400","qty":"0.5","quoteQty":"1199.99","commission":"0.08"}`},
		{name: "missing trade id", trade: `{"symbol":"ETHUSDT","orderId":8,"price":"2400","qty":"0.5","quoteQty":"1199.99","commission":"0.08","commissionAsset":"USDT"}`},
		{name: "missing raw trade symbol", trade: `{"id":81,"orderId":8,"price":"2400","qty":"0.5","quoteQty":"1199.99","commission":"0.08","commissionAsset":"USDT","time":1710000001000}`},
		{name: "mismatched raw trade symbol", trade: `{"symbol":"BTCUSDT","id":81,"orderId":8,"price":"2400","qty":"0.5","quoteQty":"1199.99","commission":"0.08","commissionAsset":"USDT","time":1710000001000}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/fapi/v1/order" {
					_, _ = w.Write([]byte(`{"orderId":8,"clientOrderId":"coid-8","symbol":"ETHUSDT","side":"BUY","origQty":"0.5","avgPrice":"2400","price":"0","executedQty":"0.5","cumQuote":"1199.99","status":"FILLED"}`))
					return
				}
				_, _ = w.Write([]byte(`[` + tc.trade + `]`))
			}))
			defer srv.Close()

			res, err := testFuturesExecutor(srv).Resolve(context.Background(), RecoveryRequest{
				PortfolioID: 13, Symbol: "ETHUSDT", ClientOrderID: "coid-8",
			}, testFuturesMeta())
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if !res.FillPending || len(res.Fills) != 0 {
				t.Fatalf("result = %+v, want no settleable fills while raw facts are incomplete", res)
			}
		})
	}
}

func testFuturesExecutor(srv *httptest.Server) *BinanceExecutor {
	return &BinanceExecutor{
		baseURL: srv.URL, httpClient: httpclient.New(&http.Client{}, noopExtAPILogger{}, "binance_test"),
		tradeLookupAttempts: 1, tradeLookupDelay: 0,
	}
}

func testFuturesMeta() portfoliometa.Meta {
	return portfoliometa.Meta{APIKey: "key", APISecret: "secret", PositionMode: "one_way"}
}
