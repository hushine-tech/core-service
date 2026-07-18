package catalog

import (
	"context"
	"testing"
	"time"
)

func TestCatalogListMocked(t *testing.T) {
	c := NewWithFetchers(time.Hour,
		func(ctx context.Context) ([]string, error) {
			return []string{"AAAUSDT", "BBBUSDT", "BTCUSDT"}, nil
		},
		func(ctx context.Context) ([]string, error) {
			return []string{"BTCUSDT", "ETHUSDT"}, nil
		},
	)
	ctx := context.Background()
	syms, stale, err := c.List(ctx, MarketSpot, "BTC", 10)
	if err != nil {
		t.Fatal(err)
	}
	if stale {
		t.Fatal("unexpected stale")
	}
	if len(syms) != 1 || syms[0] != "BTCUSDT" {
		t.Fatalf("spot: %v", syms)
	}
	syms2, _, err := c.List(ctx, MarketUSDMFutures, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(syms2) != 2 {
		t.Fatalf("fut: %v", syms2)
	}
}

func TestCatalogSpotEntriesPreserveOfficialAssetMetadataWithoutSymbolSlicing(t *testing.T) {
	c := NewWithEntryFetchers(time.Hour,
		func(context.Context) ([]Entry, error) {
			return []Entry{{
				Symbol: "1000SATSUSDT", BaseAsset: "1000SATS", QuoteAsset: "USDT", Status: "TRADING", SpotTradingAllowed: true,
			}}, nil
		},
		func(context.Context) ([]Entry, error) { return nil, nil },
	)
	entries, stale, err := c.ListEntries(context.Background(), MarketSpot, "SATS", 10)
	if err != nil {
		t.Fatal(err)
	}
	if stale || len(entries) != 1 || entries[0].BaseAsset != "1000SATS" || entries[0].QuoteAsset != "USDT" || !entries[0].SpotTradingAllowed {
		t.Fatalf("entries=%#v stale=%v", entries, stale)
	}
}

func TestParseSpotCatalogEntriesUsesBinanceProvidedIdentity(t *testing.T) {
	entries, err := parseSpotCatalogEntries([]byte(`{"symbols":[{"symbol":"1000SATSUSDT","status":"TRADING","baseAsset":"1000SATS","quoteAsset":"USDT","isSpotTradingAllowed":true},{"symbol":"ETHBTC","status":"TRADING","baseAsset":"ETH","quoteAsset":"BTC","isSpotTradingAllowed":true}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Symbol != "1000SATSUSDT" || entries[0].BaseAsset != "1000SATS" {
		t.Fatalf("entries = %#v", entries)
	}
}

func TestParseMarket(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want Market
	}{
		{"spot", MarketSpot},
		{"USDM_FUTURES", MarketUSDMFutures},
		{"futures", MarketUSDMFutures},
	} {
		m, err := ParseMarket(tc.in)
		if err != nil || m != tc.want {
			t.Fatalf("%q: got %v %v want %v", tc.in, m, err, tc.want)
		}
	}
	if _, err := ParseMarket("fx"); err == nil {
		t.Fatal("expected error")
	}
}
