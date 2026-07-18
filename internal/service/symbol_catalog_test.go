package service

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/catalog"
)

func TestListSymbolsSpotPreservesProviderAssetMetadata(t *testing.T) {
	symbols := catalog.NewWithEntryFetchers(time.Hour,
		func(context.Context) ([]catalog.Entry, error) {
			return []catalog.Entry{{
				Symbol:             "1000SATSUSDT",
				BaseAsset:          "1000SATS",
				QuoteAsset:         "USDT",
				Status:             "TRADING",
				SpotTradingAllowed: true,
			}}, nil
		},
		func(context.Context) ([]catalog.Entry, error) { return nil, nil },
	)
	svc := &PortfolioGRPCService{symbols: symbols}

	resp, err := svc.ListSymbols(context.Background(), &portfoliov1.ListSymbolsRequest{
		Market: "spot",
		Query:  "SATS",
		Limit:  10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetSymbols()) != 1 || resp.GetSymbols()[0] != "1000SATSUSDT" {
		t.Fatalf("symbols = %v", resp.GetSymbols())
	}
	if len(resp.GetEntries()) != 1 {
		t.Fatalf("entries = %#v", resp.GetEntries())
	}
	entry := resp.GetEntries()[0]
	if entry.GetSymbol() != "1000SATSUSDT" || entry.GetBaseAsset() != "1000SATS" || entry.GetQuoteAsset() != "USDT" || entry.GetStatus() != "TRADING" || !entry.GetSpotTradingAllowed() {
		t.Fatalf("entry = %#v", entry)
	}
}
