package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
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
		if asset.Asset == "BTCUSDT" || asset.Symbol == "BTCUSDT" {
			t.Fatalf("trading symbol leaked into asset wallet: %#v", asset)
		}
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
