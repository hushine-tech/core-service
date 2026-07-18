package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSpotAccountFiltersAndOpenOrdersUseSignedOfficialEndpoints(t *testing.T) {
	hits := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits[r.URL.Path]++
		if r.Header.Get("X-MBX-APIKEY") != "key" {
			t.Errorf("api key=%q", r.Header.Get("X-MBX-APIKEY"))
		}
		if err := r.ParseForm(); err != nil {
			t.Errorf("ParseForm: %v", err)
		}
		if r.Form.Get("signature") == "" || r.Form.Get("timestamp") == "" {
			t.Errorf("signed form=%v", r.Form)
		}
		switch r.URL.Path {
		case "/api/v3/myFilters":
			if r.Form.Get("symbol") != "BTCUSDT" {
				t.Errorf("symbol=%q", r.Form.Get("symbol"))
			}
			_, _ = w.Write([]byte(`{
				"exchangeFilters":[{"filterType":"EXCHANGE_MAX_NUM_ORDERS","maxNumOrders":1000}],
				"symbolFilters":[{"filterType":"MAX_NUM_ORDERS","maxNumOrders":50}],
				"assetFilters":[{"filterType":"MAX_ASSET","asset":"BTC","limit":"100.00000000"}]
			}`))
		case "/api/v3/openOrders":
			_, _ = w.Write([]byte(`[
				{"symbol":"BTCUSDT","side":"BUY","origQty":"0.30000000","executedQty":"0.10000000"},
				{"symbol":"ETHUSDT","side":"SELL","origQty":"1.00000000","executedQty":"0.00000000"}
			]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	filters, orders, err := readSpotAccountRiskFacts(context.Background(), srv.URL, srv.Client(), "BTCUSDT", testParsedCredential())
	if err != nil {
		t.Fatalf("readSpotAccountRiskFacts: %v", err)
	}
	if hits["/api/v3/myFilters"] != 1 || hits["/api/v3/openOrders"] != 1 {
		t.Fatalf("hits=%v", hits)
	}
	if len(filters.ExchangeFilters) != 1 || filters.ExchangeFilters[0].MaxNumOrders != 1000 || len(filters.SymbolFilters) != 1 || filters.SymbolFilters[0].MaxNumOrders != 50 {
		t.Fatalf("filters=%+v", filters)
	}
	if len(filters.AssetFilters) != 1 || filters.AssetFilters[0].Asset != "BTC" || filters.AssetFilters[0].Limit != "100.00000000" {
		t.Fatalf("asset filters=%+v", filters.AssetFilters)
	}
	if len(orders) != 2 || orders[0].OrigQtyDecimal != "0.30000000" || orders[0].ExecutedQtyDecimal != "0.10000000" {
		t.Fatalf("orders=%+v", orders)
	}
}

func TestSpotAccountFiltersFailClosed(t *testing.T) {
	for _, path := range []string{"/api/v3/myFilters", "/api/v3/openOrders"} {
		t.Run(path, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == path {
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(`{"code":-2015,"msg":"permission denied"}`))
					return
				}
				if r.URL.Path == "/api/v3/myFilters" {
					_, _ = w.Write([]byte(`{"exchangeFilters":[],"symbolFilters":[],"assetFilters":[]}`))
					return
				}
				_, _ = w.Write([]byte(`[]`))
			}))
			defer srv.Close()
			if _, _, err := readSpotAccountRiskFacts(context.Background(), srv.URL, srv.Client(), "BTCUSDT", testParsedCredential()); err == nil {
				t.Fatal("readSpotAccountRiskFacts error=nil")
			}
		})
	}
}
