package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type spotAccountTestServer struct {
	server   *httptest.Server
	mu       sync.Mutex
	requests []string
	response string
	status   int
}

func newSpotAccountTestServer(t *testing.T, status int, response string) *spotAccountTestServer {
	t.Helper()
	fixture := &spotAccountTestServer{status: status, response: response}
	fixture.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fixture.mu.Lock()
		fixture.requests = append(fixture.requests, r.Method+" "+r.URL.Path)
		fixture.mu.Unlock()
		if r.URL.Path != "/api/v3/account" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			t.Fatalf("method = %s, want GET", r.Method)
		}
		if r.Header.Get("X-MBX-APIKEY") != "spot-key" {
			t.Fatalf("X-MBX-APIKEY = %q", r.Header.Get("X-MBX-APIKEY"))
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			t.Fatal(err)
		}
		if query.Get("timestamp") == "" || query.Get("signature") == "" {
			t.Fatalf("signed query is incomplete: %v", query)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(fixture.status)
		_, _ = w.Write([]byte(fixture.response))
	}))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func (s *spotAccountTestServer) requestPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

func TestSpotSnapshotUsesOfficialAccountEndpointOnly(t *testing.T) {
	server := newSpotAccountTestServer(t, http.StatusOK, `{
		"canTrade":true,
		"accountType":"SPOT",
		"permissions":["SPOT"],
		"balances":[
			{"asset":"USDT","free":"100.01000000","locked":"0.00000000"},
			{"asset":"BTC","free":"0.25000000","locked":"0.01000000"},
			{"asset":"BNB","free":"1.00000000","locked":"0.00000000"},
			{"asset":"ETH","free":"0.00000000","locked":"0.00000000"}
		]
	}`)
	reader := newSpotAccountReaderForTest(t, server.server.URL)

	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), spotAccountSnapshotRequest())
	if err != nil {
		t.Fatal(err)
	}
	if got := server.requestPaths(); len(got) != 1 || got[0] != "GET /api/v3/account" {
		t.Fatalf("requests = %#v, want official Spot account endpoint only", got)
	}
	if snapshot.SpotAccount == nil || !snapshot.SpotAccount.CanTrade || snapshot.SpotAccount.AccountType != "SPOT" {
		t.Fatalf("spot account capability = %#v", snapshot.SpotAccount)
	}
	if len(snapshot.Balances) != 3 {
		t.Fatalf("balances = %#v, want three non-zero assets", snapshot.Balances)
	}
	assertSpotBalance(t, snapshot.Balances, "USDT", "100.01000000", "0.00000000")
	assertSpotBalance(t, snapshot.Balances, "BTC", "0.25000000", "0.01000000")
	assertSpotBalance(t, snapshot.Balances, "BNB", "1.00000000", "0.00000000")
	if snapshot.OnlineInfo == nil || len(snapshot.OnlineInfo.Spot.Assets) != 3 {
		t.Fatalf("canonical online wallet = %#v", snapshot.OnlineInfo)
	}
	for _, asset := range snapshot.OnlineInfo.Spot.Assets {
		if asset.Asset == "BTCUSDT" {
			t.Fatalf("trading symbol leaked into asset wallet: %#v", asset)
		}
	}
	if err := snapshot.OnlineInfo.Spot.Validate(); err != nil {
		t.Fatalf("Binance Spot wallet is not canonical: %v", err)
	}
}

func TestSpotSnapshotRetainsZeroUSDTAnchor(t *testing.T) {
	server := newSpotAccountTestServer(t, http.StatusOK, `{
		"canTrade":true,"accountType":"SPOT","permissions":["SPOT"],
		"balances":[
			{"asset":"USDT","free":"0.00000000","locked":"0.00000000"},
			{"asset":"BTC","free":"0.00000000","locked":"0.00000000"}
		]
	}`)
	reader := newSpotAccountReaderForTest(t, server.server.URL)
	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), spotAccountSnapshotRequest())
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.OnlineInfo == nil || len(snapshot.OnlineInfo.Spot.Assets) != 1 || snapshot.OnlineInfo.Spot.Assets[0].Asset != "USDT" {
		t.Fatalf("zero-balance canonical Spot wallet = %+v, want a USDT anchor and no zero pseudo holdings", snapshot.OnlineInfo)
	}
	if snapshot.OnlineInfo.Spot.Assets[0].FreeDecimal != "0.00000000" || snapshot.OnlineInfo.Spot.Assets[0].LockedDecimal != "0.00000000" {
		t.Fatalf("zero USDT exact balance = %+v", snapshot.OnlineInfo.Spot.Assets[0])
	}
}

func TestSpotSnapshotRejectsNonCanonicalBinanceAssetCodeWithoutNormalizing(t *testing.T) {
	server := newSpotAccountTestServer(t, http.StatusOK, `{
		"canTrade":true,"accountType":"SPOT","permissions":["SPOT"],
		"balances":[{"asset":"usdt","free":"1.00000000","locked":"0.00000000"}]
	}`)
	reader := newSpotAccountReaderForTest(t, server.server.URL)
	if _, err := reader.ReadPortfolioSnapshot(context.Background(), spotAccountSnapshotRequest()); err == nil {
		t.Fatal("lowercase Binance asset code was normalized instead of rejected")
	}
}

func TestSpotSnapshotValuesRequestedSymbolThroughMetadataBaseAssetMapping(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v3/account":
			_, _ = w.Write([]byte(`{"canTrade":true,"accountType":"SPOT","permissions":["SPOT"],"balances":[{"asset":"USDT","free":"100.00000000","locked":"0.00000000"},{"asset":"BTC","free":"0.10000000","locked":"0.00000000"}]}`))
		case "/api/v3/exchangeInfo":
			_, _ = w.Write([]byte(officialSpotExchangeInfoJSON("BTCUSDT")))
		case "/api/v3/ticker/price":
			if r.URL.Query().Get("symbol") != "BTCUSDT" {
				t.Fatalf("ticker symbol=%q, want BTCUSDT", r.URL.Query().Get("symbol"))
			}
			_, _ = w.Write([]byte(`{"symbol":"BTCUSDT","price":"50000.00000000"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	reader := newSpotAccountReaderForTest(t, server.URL)
	request := spotAccountSnapshotRequest()
	request.Symbols = []string{"BTCUSDT"}

	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.TotalValue != 5100 || snapshot.WalletBalance != 5100 || snapshot.AvailableBalance != 100 {
		t.Fatalf("valued totals=%v/%v/%v, want 5100/5100/100", snapshot.TotalValue, snapshot.WalletBalance, snapshot.AvailableBalance)
	}
	if snapshot.OnlineInfo == nil || len(snapshot.OnlineInfo.Spot.Assets) != 2 || snapshot.OnlineInfo.Spot.Assets[1].Asset != "BTC" ||
		snapshot.OnlineInfo.Spot.Assets[1].PriceDecimal == nil || *snapshot.OnlineInfo.Spot.Assets[1].PriceDecimal != "50000.00000000" {
		t.Fatalf("metadata-valued wallet=%+v", snapshot.OnlineInfo)
	}
	if len(snapshot.Balances) != 2 || snapshot.Balances[1].Asset != "BTC" || snapshot.Balances[1].ValueUSDT != 5000 {
		t.Fatalf("valued balances=%+v", snapshot.Balances)
	}
	mu.Lock()
	gotPaths := append([]string(nil), paths...)
	mu.Unlock()
	wantPaths := []string{"/api/v3/account", "/api/v3/exchangeInfo", "/api/v3/ticker/price"}
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("requests=%v, want %v", gotPaths, wantPaths)
	}
}

func TestSpotSnapshotBatchesRequestedTickerPrices(t *testing.T) {
	var mu sync.Mutex
	tickerCalls := 0
	tickerQueries := make([]url.Values, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v3/account":
			_, _ = w.Write([]byte(`{"canTrade":true,"accountType":"SPOT","permissions":["SPOT"],"balances":[{"asset":"USDT","free":"100.00000000","locked":"0.00000000"},{"asset":"BTC","free":"0.10000000","locked":"0.00000000"},{"asset":"ETH","free":"2.00000000","locked":"0.00000000"}]}`))
		case "/api/v3/exchangeInfo":
			_, _ = w.Write([]byte(`{"symbols":[` + officialSpotSymbolJSON("BTCUSDT") + `,` + officialSpotSymbolJSON("ETHUSDT") + `]}`))
		case "/api/v3/ticker/price":
			mu.Lock()
			tickerCalls++
			tickerQueries = append(tickerQueries, r.URL.Query())
			mu.Unlock()
			if r.URL.Query().Get("symbols") != "" {
				_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","price":"50000.00000000"},{"symbol":"ETHUSDT","price":"3000.00000000"}]`))
				return
			}
			if r.URL.Query().Get("symbol") == "BTCUSDT" {
				_, _ = w.Write([]byte(`{"symbol":"BTCUSDT","price":"50000.00000000"}`))
				return
			}
			_, _ = w.Write([]byte(`{"symbol":"ETHUSDT","price":"3000.00000000"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	reader := newSpotAccountReaderForTest(t, server.URL)
	request := spotAccountSnapshotRequest()
	request.Symbols = []string{"BTCUSDT", "ETHUSDT"}

	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.TotalValue != 11100 || len(snapshot.SpotSymbols) != 2 {
		t.Fatalf("snapshot total/metadata=%v/%d, want 11100/2", snapshot.TotalValue, len(snapshot.SpotSymbols))
	}
	mu.Lock()
	defer mu.Unlock()
	if tickerCalls != 1 {
		t.Fatalf("ticker calls=%d queries=%v, want one batch request", tickerCalls, tickerQueries)
	}
	if got := tickerQueries[0].Get("symbols"); got != `["BTCUSDT","ETHUSDT"]` {
		t.Fatalf("ticker symbols=%q, want exact Binance JSON array", got)
	}
}

func TestSpotTickerSchemaErrorReportsTickerEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/ticker/price" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"symbol":"BTCUSDT","price":"not-a-decimal"}`))
	}))
	t.Cleanup(server.Close)

	_, err := readSpotTickerPrices(context.Background(), server.URL, server.Client(), []string{"BTCUSDT"})
	if err == nil {
		t.Fatal("readSpotTickerPrices() error = nil, want schema error")
	}
	var typed adapter.Error
	if !errors.As(err, &typed) {
		t.Fatalf("readSpotTickerPrices() error = %T %v, want adapter.Error", err, err)
	}
	if typed.Endpoint != "/api/v3/ticker/price" {
		t.Fatalf("ticker error endpoint = %q, want /api/v3/ticker/price", typed.Endpoint)
	}
}

func TestSpotAccountClassifiesTradingDisabledSignaturePermissionAndSchema(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		response string
		code     string
	}{
		{name: "trading disabled", status: http.StatusOK, response: `{"canTrade":false,"accountType":"SPOT","permissions":["SPOT"],"balances":[]}`, code: "SPOT_ACCOUNT_TRADING_DISABLED"},
		{name: "signature", status: http.StatusBadRequest, response: `{"code":-1022,"msg":"Signature for this request is not valid."}`, code: "SPOT_ACCOUNT_SIGNATURE"},
		{name: "permission", status: http.StatusUnauthorized, response: `{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`, code: "SPOT_ACCOUNT_PERMISSION"},
		{name: "missing balances", status: http.StatusOK, response: `{"canTrade":true,"accountType":"SPOT","permissions":["SPOT"]}`, code: "SPOT_ACCOUNT_SCHEMA"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := newSpotAccountTestServer(t, tc.status, tc.response)
			reader := newSpotAccountReaderForTest(t, server.server.URL)
			_, err := reader.ReadPortfolioSnapshot(context.Background(), spotAccountSnapshotRequest())
			requireSpotAdapterErrorCode(t, err, tc.code)
		})
	}
}

func newSpotAccountReaderForTest(t *testing.T, baseURL string) adapter.PortfolioSnapshotReader {
	t.Helper()
	route := adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketSpot,
	}
	factory := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: baseURL})
	reader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatalf("PortfolioSnapshotReader() error = %v", err)
	}
	return reader
}

func spotAccountSnapshotRequest() adapter.PortfolioSnapshotRequest {
	return adapter.PortfolioSnapshotRequest{
		UserID:      7,
		PortfolioID: 11,
		VenueID:     22,
		Credential: adapter.ParsedCredential{
			Exchange:    domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo,
			Metadata: map[string]string{
				"api_key":    "spot-key",
				"api_secret": "spot-secret",
			},
		},
	}
}

func assertSpotBalance(t *testing.T, balances []adapter.BalanceEntry, asset, free, locked string) {
	t.Helper()
	for _, balance := range balances {
		if balance.Asset != asset {
			continue
		}
		if balance.AvailableDecimal != free || balance.LockedDecimal != locked {
			t.Fatalf("%s balance = %#v", asset, balance)
		}
		return
	}
	t.Fatalf("asset %s missing from %#v", asset, balances)
}

func requireSpotAdapterErrorCode(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %s", want)
	}
	var typed adapter.Error
	if !errors.As(err, &typed) || typed.Code != want {
		t.Fatalf("error = %v, want adapter code %s", err, want)
	}
}
