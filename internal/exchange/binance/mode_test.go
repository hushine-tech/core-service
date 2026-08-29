package binance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
)

func TestFuturesModeReaderReadsCanonicalModesFromSignedBinanceEndpoints(t *testing.T) {
	mock := mockserver.New()
	if err := mock.SetFuturesPositionMode("hedge"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []struct {
		symbol string
		mode   string
	}{
		{symbol: "BTCUSDT", mode: "isolated"},
		{symbol: "ETHUSDT", mode: "cross"},
		{symbol: "ZECUSDT", mode: "isolated"},
	} {
		if err := mock.SetFuturesSymbolMarginMode(mode.symbol, mode.mode); err != nil {
			t.Fatal(err)
		}
	}
	server := mock.StartHTTP(t)
	defer server.Close()

	route := adapter.Route{VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	factory := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL})
	reader, err := factory.FuturesModeReader()
	if err != nil {
		t.Fatal(err)
	}
	credential := testFuturesModeCredential(route)

	position, err := reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{
		VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market, Credential: credential,
	})
	if err != nil || position != "hedge" {
		t.Fatalf("GetFuturesPositionMode() = %q, %v", position, err)
	}
	for _, want := range []struct {
		symbol string
		mode   string
	}{
		{symbol: "BTCUSDT", mode: "isolated"},
		{symbol: "ETHUSDT", mode: "cross"},
		{symbol: "ZECUSDT", mode: "isolated"},
	} {
		got, err := reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{
			VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market, Symbol: want.symbol, Credential: credential,
		})
		if err != nil || got != want.mode {
			t.Fatalf("GetFuturesSymbolMarginMode(%q) = %q, %v; want %q", want.symbol, got, err, want.mode)
		}
	}
	for _, path := range []string{"/fapi/v1/positionSide/dual", "/fapi/v1/symbolConfig"} {
		record, ok := mock.LastRequest(path)
		if !ok || record.Method != http.MethodGet || record.Params.Get("timestamp") == "" || record.Params.Get("signature") == "" {
			t.Fatalf("signed %s request = %#v found=%t", path, record, ok)
		}
	}
}

func TestFuturesModeReaderFailsClosedForInvalidResponsesAndRequests(t *testing.T) {
	route := adapter.Route{VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	credential := testFuturesModeCredential(route)

	t.Run("missing symbol", func(t *testing.T) {
		reader := futuresModeReader{}
		_, err := reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
		if err == nil {
			t.Fatal("GetFuturesSymbolMarginMode() error = nil, want failure")
		}
	})
	t.Run("missing credentials", func(t *testing.T) {
		reader := futuresModeReader{}
		_, err := reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{})
		if !errors.Is(err, ErrInvalidCredential) {
			t.Fatalf("GetFuturesPositionMode() error = %v, want invalid credential", err)
		}
	})
	t.Run("malformed position response", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/fapi/v1/positionSide/dual" {
				_, _ = w.Write([]byte(`{"dualSidePosition":"false"}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()
		reader := futuresModeReader{baseURL: server.URL, httpClient: server.Client()}
		_, err := reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
		if err == nil {
			t.Fatal("GetFuturesPositionMode() error = nil, want malformed response failure")
		}
	})
	t.Run("exchange rejects credentials", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`))
		}))
		defer server.Close()
		reader := futuresModeReader{baseURL: server.URL, httpClient: server.Client()}
		_, err := reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
		if err == nil {
			t.Fatal("GetFuturesPositionMode() error = nil, want authorization failure")
		}
	})
	t.Run("normalizes Binance margin alias", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/fapi/v1/symbolConfig" {
				_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","marginType":"CROSSED"}]`))
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()
		reader := futuresModeReader{baseURL: server.URL, httpClient: server.Client()}
		got, err := reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
		if err != nil || got != "cross" {
			t.Fatalf("GetFuturesSymbolMarginMode() = %q, %v; want cross", got, err)
		}
	})
	t.Run("multiple symbol configurations", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/fapi/v1/symbolConfig" {
				_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","marginType":"cross"},{"symbol":"ETHUSDT","marginType":"isolated"}]`))
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()
		reader := futuresModeReader{baseURL: server.URL, httpClient: server.Client()}
		_, err := reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
		if err == nil {
			t.Fatal("GetFuturesSymbolMarginMode() error = nil, want ambiguous response failure")
		}
	})
	t.Run("missing exact symbol response", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/fapi/v1/symbolConfig" {
				_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","marginType":"CROSSED"}]`))
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()
		reader := futuresModeReader{baseURL: server.URL, httpClient: server.Client()}
		_, err := reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
		if err == nil {
			t.Fatal("GetFuturesSymbolMarginMode() error = nil, want missing symbol failure")
		}
	})
	t.Run("transport", func(t *testing.T) {
		reader := futuresModeReader{baseURL: "http://127.0.0.1:1", httpClient: &http.Client{}}
		_, err := reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
		if err == nil {
			t.Fatal("GetFuturesPositionMode() error = nil, want transport failure")
		}
	})
}

func TestFuturesModeReaderRejectsDuplicateAuthoritativeJSONMembers(t *testing.T) {
	route := adapter.Route{VenueID: 22, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	credential := testFuturesModeCredential(route)
	tests := []struct {
		name string
		path string
		body string
		read func(futuresModeReader) (string, error)
	}{
		{
			name: "repeated dualSidePosition", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"dualSidePosition":false}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "conflicting dualSidePosition", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"dualSidePosition":true}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "repeated Unicode-fold dualSidePosition", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"dualſidePosition":false}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "conflicting Unicode-fold dualSidePosition", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"dualſidePosition":true}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "repeated position error code", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"code":0,"code":0}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "conflicting position error message", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"msg":"first","msg":"second"}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "repeated Unicode-fold position error message", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"msg":"first","mſg":"first"}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "conflicting Unicode-fold position error message", path: "/fapi/v1/positionSide/dual",
			body: `{"dualSidePosition":false,"msg":"first","mſg":"second"}`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesPositionMode(context.Background(), adapter.FuturesModeRequest{Credential: credential})
			},
		},
		{
			name: "repeated symbol", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","symbol":"ETHUSDT","marginType":"cross"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "conflicting symbol", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"BTCUSDT","symbol":"ETHUSDT","marginType":"cross"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "repeated Unicode-fold symbol", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","ſymbol":"ETHUSDT","marginType":"cross"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "conflicting Unicode-fold symbol", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"BTCUSDT","ſymbol":"ETHUSDT","marginType":"cross"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "repeated marginType", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","marginType":"cross","marginType":"cross"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "conflicting marginType", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","marginType":"cross","marginType":"isolated"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "conflicting symbolConfig error code", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","marginType":"cross","code":1,"code":0}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "repeated symbolConfig error message", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","marginType":"cross","msg":"first","msg":"first"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
		{
			name: "conflicting Unicode-fold symbolConfig error message", path: "/fapi/v1/symbolConfig",
			body: `[{"symbol":"ETHUSDT","marginType":"cross","msg":"first","mſg":"second"}]`,
			read: func(reader futuresModeReader) (string, error) {
				return reader.GetFuturesSymbolMarginMode(context.Background(), adapter.FuturesModeRequest{Symbol: "ETHUSDT", Credential: credential})
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			got, err := tc.read(futuresModeReader{baseURL: server.URL, httpClient: server.Client()})
			if err == nil || got != "" {
				t.Fatalf("duplicate response mode = %q, error = %v; want no mode and failure", got, err)
			}
		})
	}
}

func TestBinanceFuturesModeReaderRejectsUnsupportedMarkets(t *testing.T) {
	factory := NewFactory(adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}, nil)
	_, err := factory.FuturesModeReader()
	if !errors.Is(err, adapter.ErrCapabilityUnsupported) {
		t.Fatalf("FuturesModeReader() error = %v, want typed capability unsupported", err)
	}
}

func testFuturesModeCredential(route adapter.Route) adapter.ParsedCredential {
	return adapter.ParsedCredential{
		Exchange: route.Exchange, Environment: route.Environment,
		Metadata: map[string]string{"api_key": "key", "api_secret": "secret"},
	}
}
