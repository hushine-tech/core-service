package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestFuturesLeverageManagerReadsAndSetsLeverage(t *testing.T) {
	var getHit bool
	var postHit bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("X-MBX-APIKEY") != "key" {
			t.Fatalf("X-MBX-APIKEY = %q, want key", r.Header.Get("X-MBX-APIKEY"))
		}
		if r.URL.Query().Get("signature") == "" {
			t.Fatalf("%s missing signature", r.URL.Path)
		}
		assertLeverageSignedRequest(t, r)
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/symbolConfig":
			getHit = true
			if r.URL.Query().Get("symbol") != "ETHUSDT" {
				t.Fatalf("symbolConfig symbol = %q, want ETHUSDT", r.URL.Query().Get("symbol"))
			}
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","leverage":5,"marginType":"CROSSED"}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/fapi/v1/leverage":
			postHit = true
			if r.URL.Query().Get("symbol") != "ETHUSDT" || r.URL.Query().Get("leverage") != "1" {
				t.Fatalf("leverage query = %s, want symbol=ETHUSDT leverage=1", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{"symbol":"ETHUSDT","leverage":1,"maxNotionalValue":"1000000"}`))
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	manager := futuresLeverageManager{baseURL: srv.URL, httpClient: srv.Client()}
	current, err := manager.GetFuturesLeverage(context.Background(), adapter.FuturesLeverageRequest{
		Symbol:     "ethusdt",
		Credential: testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("GetFuturesLeverage() error = %v", err)
	}
	if current.Symbol != "ETHUSDT" || current.Leverage != 5 || current.MarginType != "cross" {
		t.Fatalf("current leverage = %+v, want ETHUSDT 5x cross", current)
	}

	updated, err := manager.SetFuturesLeverage(context.Background(), adapter.FuturesLeverageRequest{
		Symbol:     "ethusdt",
		Leverage:   1,
		Credential: testParsedCredential(),
	})
	if err != nil {
		t.Fatalf("SetFuturesLeverage() error = %v", err)
	}
	if updated.Symbol != "ETHUSDT" || updated.Leverage != 1 {
		t.Fatalf("updated leverage = %+v, want ETHUSDT 1x", updated)
	}
	if !getHit || !postHit {
		t.Fatalf("getHit=%v postHit=%v, want both true", getHit, postHit)
	}
}

func TestFuturesLeverageManagerGetFuturesLeverageCanonicalizesMarginModes(t *testing.T) {
	tests := []struct {
		name       string
		marginType string
		want       string
	}{
		{name: "Binance uppercase cross", marginType: "CROSSED", want: "cross"},
		{name: "Binance lowercase cross", marginType: "crossed", want: "cross"},
		{name: "canonical cross", marginType: "cross", want: "cross"},
		{name: "Binance uppercase isolated", marginType: "ISOLATED", want: "isolated"},
		{name: "Binance lowercase isolated", marginType: "isolated", want: "isolated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","leverage":5,"marginType":"` + tt.marginType + `"}]`))
			}))
			defer srv.Close()

			manager := futuresLeverageManager{baseURL: srv.URL, httpClient: srv.Client()}
			state, err := manager.GetFuturesLeverage(context.Background(), adapter.FuturesLeverageRequest{
				Symbol:     "ETHUSDT",
				Credential: testParsedCredential(),
			})
			if err != nil {
				t.Fatalf("GetFuturesLeverage() error = %v", err)
			}
			if got := state.MarginType; got != tt.want {
				t.Fatalf("MarginType = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFuturesLeverageManagerGetFuturesLeverageRejectsUnsupportedMarginModes(t *testing.T) {
	for _, marginType := range []string{"", "portfolio"} {
		t.Run("marginType="+marginType, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","leverage":5,"marginType":"` + marginType + `"}]`))
			}))
			defer srv.Close()

			manager := futuresLeverageManager{baseURL: srv.URL, httpClient: srv.Client()}
			_, err := manager.GetFuturesLeverage(context.Background(), adapter.FuturesLeverageRequest{
				Symbol:     "ETHUSDT",
				Credential: testParsedCredential(),
			})
			if err == nil {
				t.Fatal("GetFuturesLeverage() error = nil, want unsupported margin mode error")
			}
			if got, want := err.Error(), "unsupported Binance Futures margin mode"; got != want {
				t.Fatalf("GetFuturesLeverage() error = %q, want %q", got, want)
			}
		})
	}
}

func TestFuturesLeverageManagerSignedRequestAppendsSignatureLast(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertLeverageSignedRequest(t, r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","leverage":5,"marginType":"CROSSED"}]`))
	}))
	defer srv.Close()

	manager := futuresLeverageManager{baseURL: srv.URL, httpClient: srv.Client()}
	if _, err := manager.GetFuturesLeverage(context.Background(), adapter.FuturesLeverageRequest{
		Symbol:     "ethusdt",
		Credential: testParsedCredential(),
	}); err != nil {
		t.Fatalf("GetFuturesLeverage() error = %v", err)
	}
}

func assertLeverageSignedRequest(t *testing.T, r *http.Request) {
	t.Helper()
	raw := r.URL.RawQuery
	if !strings.Contains(raw, "timestamp=") {
		t.Fatalf("raw query missing timestamp: %q", raw)
	}
	parts := strings.Split(raw, "&signature=")
	if len(parts) != 2 {
		t.Fatalf("expected signature to be appended last, raw query = %q", raw)
	}
	if strings.Contains(parts[1], "&") {
		t.Fatalf("signature should be the final query param, raw query = %q", raw)
	}
	if got, want := parts[1], signQuery(parts[0], "secret"); got != want {
		t.Fatalf("signature = %q, want %q for payload %q", got, want, parts[0])
	}
}
