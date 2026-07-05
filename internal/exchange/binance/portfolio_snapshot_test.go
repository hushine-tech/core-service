package binance

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type recordingSymbolAwareOnlineInfoFetcher struct {
	symbols      []string
	legacyCalls  int
	symbolsCalls int
}

func (f *recordingSymbolAwareOnlineInfoFetcher) FetchOnlinePortfolioInfo(_ context.Context, _ domain.Portfolio) (domain.OnlinePortfolioInfo, error) {
	f.legacyCalls++
	return domain.OnlinePortfolioInfo{UpdatedAt: time.Unix(100, 0).UTC()}, nil
}

func (f *recordingSymbolAwareOnlineInfoFetcher) FetchOnlinePortfolioInfoForSymbols(_ context.Context, _ domain.Portfolio, symbols []string) (domain.OnlinePortfolioInfo, error) {
	f.symbolsCalls++
	f.symbols = append([]string(nil), symbols...)
	return domain.OnlinePortfolioInfo{UpdatedAt: time.Unix(100, 0).UTC()}, nil
}

func TestPortfolioSnapshotReaderForwardsRequestedMetadataSymbols(t *testing.T) {
	fetcher := &recordingSymbolAwareOnlineInfoFetcher{}
	reader := portfolioSnapshotReader{
		route:  adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
		client: fetcher,
	}

	_, err := reader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID:    7,
		PortfolioID: 11,
		VenueID:   22,
		Credential: adapter.ParsedCredential{Metadata: map[string]string{
			"api_key":    "key",
			"api_secret": "secret",
		}},
		Symbols: []string{"ETHUSDT"},
	})
	if err != nil {
		t.Fatalf("ReadPortfolioSnapshot() error = %v", err)
	}
	if fetcher.legacyCalls != 0 || fetcher.symbolsCalls != 1 {
		t.Fatalf("fetcher calls legacy=%d symbols=%d, want 0/1", fetcher.legacyCalls, fetcher.symbolsCalls)
	}
	if len(fetcher.symbols) != 1 || fetcher.symbols[0] != "ETHUSDT" {
		t.Fatalf("symbols = %+v, want [ETHUSDT]", fetcher.symbols)
	}
}
