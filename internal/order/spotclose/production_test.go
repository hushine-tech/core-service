package spotclose

import (
	"context"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type backtestWalletReaderStub struct {
	info domain.OnlinePortfolioInfo
}

func (s backtestWalletReaderStub) GetVenueWalletState(context.Context, int64, int64) (domain.OnlinePortfolioInfo, error) {
	return s.info, nil
}

func TestRoutedAccountReaderUsesPersistedCanonicalBacktestWallet(t *testing.T) {
	btcPrice := 50000.0
	reader := NewRoutedAccountReader(nil, backtestWalletReaderStub{info: domain.OnlinePortfolioInfo{
		PortfolioID: 8, Environment: domain.EnvironmentBacktest,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
			{Asset: "BTC", Free: 0.01, Locked: 0.002, FreeDecimal: "0.01000000", LockedDecimal: "0.00200000", Price: &btcPrice},
			{Asset: "USDT", Free: 100, FreeDecimal: "100.00000000", LockedDecimal: "0"},
		}},
	}})
	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID: 7, PortfolioID: 8, VenueID: 10, Exchange: domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Balances) != 2 || snapshot.Balances[0].Asset != "BTC" ||
		snapshot.Balances[0].AvailableDecimal != "0.01000000" || snapshot.Balances[0].WalletDecimal != "0.012" ||
		snapshot.Balances[0].ValueUSDT != 600 || snapshot.Balances[1].ValueUSDT != 100 {
		t.Fatalf("snapshot=%+v", snapshot)
	}
}
