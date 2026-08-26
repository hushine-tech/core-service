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
	portfolio    domain.Portfolio
	legacyCalls  int
	symbolsCalls int
}

func (f *recordingSymbolAwareOnlineInfoFetcher) FetchOnlinePortfolioInfo(_ context.Context, portfolio domain.Portfolio) (domain.OnlinePortfolioInfo, error) {
	f.legacyCalls++
	f.portfolio = portfolio
	return domain.OnlinePortfolioInfo{UpdatedAt: time.Unix(100, 0).UTC()}, nil
}

func (f *recordingSymbolAwareOnlineInfoFetcher) FetchOnlinePortfolioInfoForSymbols(_ context.Context, portfolio domain.Portfolio, symbols []string) (domain.OnlinePortfolioInfo, error) {
	f.symbolsCalls++
	f.portfolio = portfolio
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
		UserID:       7,
		PortfolioID:  11,
		VenueID:      22,
		MarginMode:   "cross",
		PositionMode: "one_way",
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
	if fetcher.portfolio.MarginMode != "cross" || fetcher.portfolio.PositionMode != "one_way" {
		t.Fatalf(
			"portfolio modes = %q/%q, want cross/one_way from venue request",
			fetcher.portfolio.MarginMode,
			fetcher.portfolio.PositionMode,
		)
	}
}

type exactPositionOnlineInfoFetcher struct{}

func (exactPositionOnlineInfoFetcher) FetchOnlinePortfolioInfo(context.Context, domain.Portfolio) (domain.OnlinePortfolioInfo, error) {
	return domain.OnlinePortfolioInfo{Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{{
		Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross",
		PositionQty: 0.5, SignedQtyDecimal: "0.500000000000000001",
	}}}, UpdatedAt: time.Unix(100, 0).UTC()}, nil
}

func TestPortfolioSnapshotReaderPreservesExactSignedPositionQuantity(t *testing.T) {
	reader := portfolioSnapshotReader{
		route:  adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
		client: exactPositionOnlineInfoFetcher{},
	}
	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID: 7, PortfolioID: 11, VenueID: 22,
		Credential: adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Positions) != 1 || snapshot.Positions[0].SignedQtyDecimal != "0.500000000000000001" ||
		snapshot.Positions[0].VenueID != 22 || snapshot.OnlineInfo.Futures.Positions[0].VenueID != 22 {
		t.Fatalf("snapshot positions = %+v", snapshot.Positions)
	}
}
