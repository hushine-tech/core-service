package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSpotReferencePricePrecedenceAndFallback(t *testing.T) {
	t.Run("non null reference wins", func(t *testing.T) {
		avgHits := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v3/referencePrice":
				_, _ = w.Write([]byte(`{"symbol":"BTCUSDT","referencePrice":"50000.01000000"}`))
			case "/api/v3/avgPrice":
				avgHits++
				_, _ = w.Write([]byte(`{"mins":5,"price":"49999"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		fact, err := readSpotReferencePrice(context.Background(), srv.URL, srv.Client(), "BTCUSDT", 5)
		if err != nil {
			t.Fatalf("readSpotReferencePrice: %v", err)
		}
		if fact.ReferencePriceDecimal != "50000.01000000" || fact.AveragePriceDecimal != "" || avgHits != 0 {
			t.Fatalf("fact=%+v avgHits=%d", fact, avgHits)
		}
	})

	for _, response := range []string{
		`{"symbol":"BTCUSDT","referencePrice":null}`,
		`{"code":-2043,"msg":"reference price unavailable"}`,
	} {
		t.Run("documented fallback "+response, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v3/referencePrice":
					_, _ = w.Write([]byte(response))
				case "/api/v3/avgPrice":
					_, _ = w.Write([]byte(`{"mins":5,"price":"49999.99000000"}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			fact, err := readSpotReferencePrice(context.Background(), srv.URL, srv.Client(), "BTCUSDT", 5)
			if err != nil {
				t.Fatalf("readSpotReferencePrice: %v", err)
			}
			if fact.ReferencePriceDecimal != "49999.99000000" || fact.AveragePriceDecimal != "49999.99000000" || fact.AveragePriceMins != 5 {
				t.Fatalf("fact=%+v", fact)
			}
		})
	}
}

func TestSpotReferencePriceFailsClosedOnMalformedOrMismatchedFacts(t *testing.T) {
	tests := []struct {
		name      string
		reference string
		average   string
	}{
		{name: "malformed reference", reference: `{"referencePrice":"1e8"}`},
		{name: "unexpected code", reference: `{"code":-1000,"msg":"bad"}`},
		{name: "average mins mismatch", reference: `{"referencePrice":null}`, average: `{"mins":1,"price":"50000"}`},
		{name: "malformed average", reference: `{"code":-2043}`, average: `{"mins":5,"price":"NaN"}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v3/referencePrice" {
					_, _ = w.Write([]byte(tc.reference))
					return
				}
				_, _ = w.Write([]byte(tc.average))
			}))
			defer srv.Close()
			if _, err := readSpotReferencePrice(context.Background(), srv.URL, srv.Client(), "BTCUSDT", 5); err == nil {
				t.Fatal("readSpotReferencePrice error=nil")
			}
		})
	}
}
