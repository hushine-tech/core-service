package exchange

import (
	"context"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

// MockOnlineInfoFetcher returns deterministic wallet data without calling Binance (integration / dev).
type MockOnlineInfoFetcher struct {
	// Fixed is merged into each response; PortfolioID and UpdatedAt are set per call.
	Fixed domain.OnlinePortfolioInfo
}

// NewIntegrationMockFetcher builds a mock that yields recognizable balances for assertions.
func NewIntegrationMockFetcher() *MockOnlineInfoFetcher {
	return &MockOnlineInfoFetcher{
		Fixed: domain.OnlinePortfolioInfo{
			Futures: domain.FuturesWallet{
				MarginMode:         "cross",
				PositionMode:       "one_way",
				WalletBalance:      8888.5,
				AvailableBalance:   7777.25,
				TotalUnrealizedPnl: 42,
				UnrealizedPnl:      42,
				TotalMarginBalance: 8930.5,
				MarginBalance:      8930.5,
			},
			Spot: domain.SpotWallet{
				Assets: []domain.SpotAsset{{
					Asset: "USDT", FreeDecimal: "100", LockedDecimal: "10",
				}},
			},
			TotalValue:       9040.5,
			WalletBalance:    8888.5,
			AvailableBalance: 7777.25,
		},
	}
}

// FetchOnlinePortfolioInfo implements OnlineInfoFetcher with per-portfolio context.
// Credentials on the portfolio are not required for the mock — this lets dev /
// integration setups continue to work without wiring real testnet keys.
func (m *MockOnlineInfoFetcher) FetchOnlinePortfolioInfo(_ context.Context, portfolio domain.Portfolio) (domain.OnlinePortfolioInfo, error) {
	info := m.Fixed
	info.PortfolioID = portfolio.PortfolioID
	info.UpdatedAt = time.Now().UTC()
	return info, nil
}
