package walletmetrics

import (
	"math"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
)

func TestSpotEstimatedExchangeAligned_pricedAsset(t *testing.T) {
	p := "2"
	sw := domain.SpotWallet{Assets: []domain.SpotAsset{
		{Asset: "USDT", FreeDecimal: "10", LockedDecimal: "1"},
		{Asset: "BTC", FreeDecimal: "0.5", LockedDecimal: "0.1", PriceDecimal: &p},
	}}
	got, err := SpotEstimatedExchangeAligned(sw)
	if err != nil {
		t.Fatal(err)
	}
	want := 11 + (0.5+0.1)*2 // 12.2
	if got != want {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestSpotEstimatedExchangeAlignedCanonicalAssets(t *testing.T) {
	price := "50000"
	wallet := domain.SpotWallet{Assets: []domain.SpotAsset{
		{Asset: "USDT", FreeDecimal: "100", LockedDecimal: "5"},
		{Asset: "BTC", FreeDecimal: "0.2", LockedDecimal: "0.1", PriceDecimal: &price},
	}}

	got, err := SpotEstimatedExchangeAligned(wallet)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(got-15_105) > 1e-9 {
		t.Fatalf("SpotEstimatedExchangeAligned() = %v, want 15105", got)
	}
}

func TestSpotEstimatedExchangeAlignedRejectsInvalidExactDecimal(t *testing.T) {
	wallet := domain.SpotWallet{Assets: []domain.SpotAsset{{
		Asset: "USDT", FreeDecimal: "not-a-number", LockedDecimal: "0",
	}}}
	if _, err := SpotEstimatedExchangeAligned(wallet); err == nil {
		t.Fatal("invalid exact Spot balance was silently valued")
	}
}

func TestComputeDisplay_binanceLive_matchesTotal(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentLive,
		TotalValue:  9020,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "USDT", FreeDecimal: "100", LockedDecimal: "10",
		}}},
		Futures: domain.FuturesWallet{
			WalletBalance: 8910,
		},
	}
	b, err := ComputeDisplay(info)
	if err != nil {
		t.Fatal(err)
	}
	if b.SpotEstimated != 110 {
		t.Fatalf("spot EV got %v want 110", b.SpotEstimated)
	}
	if b.FuturesEquity != 8910 {
		t.Fatalf("futures got %v want 8910", b.FuturesEquity)
	}
	if !b.Authoritative {
		t.Fatal("expected authoritative")
	}
}

func TestComputeDisplay_isolatedFlat(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentBacktest,
		TotalValue:  2000,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "USDT", FreeDecimal: "1000", LockedDecimal: "0",
		}}},
		Futures: domain.FuturesWallet{
			PositionMode: "one_way",
			Positions: []domain.FuturesPosition{
				{Symbol: "BTCUSDT", MarginMode: "isolated", InitialBalance: 1000, Leverage: 10, FeeRate: 0.0004},
			},
		},
	}
	b, err := ComputeDisplay(info)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Authoritative {
		t.Fatalf("expected authoritative se=%v fe=%v total=%v", b.SpotEstimated, b.FuturesEquity, info.TotalValue)
	}
	if b.PositionDisplay == nil || len(b.PositionDisplay) != 1 || b.PositionDisplay[0] == nil || *b.PositionDisplay[0] != 1000 {
		t.Fatalf("position display %+v", b.PositionDisplay)
	}
}

func TestComputeDisplay_isolatedOpen(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentBacktest,
		TotalValue:  1500,
		Spot:        domain.SpotWallet{},
		Futures: domain.FuturesWallet{
			PositionMode: "one_way",
			Positions: []domain.FuturesPosition{
				{
					Symbol: "BTCUSDT", MarginMode: "isolated", InitialBalance: 1000, Leverage: 10, FeeRate: 0.0004,
					Qty: 0.1, EntryPrice: 50000, MarkPrice: 50000, UnrealizedPnl: 500,
				},
			},
		},
	}
	b, err := ComputeDisplay(info)
	if err != nil {
		t.Fatal(err)
	}
	// IM = 0.1 * 50000 / 10 = 500; row = 500 + 1000 + 500 = 2000 — may not match TotalValue 1500
	// fe2 fallback: 1500 - 0 = 1500
	if b.FuturesEquity != 1500 {
		t.Fatalf("futures equity got %v want 1500 (fallback to total-se)", b.FuturesEquity)
	}
	if !b.Authoritative {
		t.Fatal("expected authoritative via fallback")
	}
}

func TestComputeDisplay_crossWithPositions(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentBacktest,
		TotalValue:  10050,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "USDT", FreeDecimal: "50", LockedDecimal: "0",
		}}},
		Futures: domain.FuturesWallet{
			PositionMode:   "one_way",
			InitialBalance: 10000,
			WalletBalance:  10000,
			Positions: []domain.FuturesPosition{
				{Symbol: "BTCUSDT", MarginMode: "cross", Qty: 0.01, Leverage: 10, MarkPrice: 50000, EntryPrice: 50000},
			},
		},
	}
	b, err := ComputeDisplay(info)
	if err != nil {
		t.Fatal(err)
	}
	// IM = 0.01 * 50000 / 10 = 50; futures eq = 10000 + 0 + 50 = 10050
	if b.FuturesEquity < 10000 {
		t.Fatalf("futures equity unexpectedly low: %v", b.FuturesEquity)
	}
	if !b.Authoritative {
		t.Fatalf("not authoritative se=%v fe=%v", b.SpotEstimated, b.FuturesEquity)
	}
	if len(b.PositionDisplay) != 1 || b.PositionDisplay[0] != nil {
		t.Fatalf("cross position display=%+v, want one absent row", b.PositionDisplay)
	}
}

func TestComputeDisplay_mixedMarginPositionsOnlyDisplayIsolatedRows(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentBacktest,
		Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{
			{Symbol: "BTCUSDT", MarginMode: "cross", Qty: 1, EntryPrice: 100, MarkPrice: 110, Leverage: 10},
			{Symbol: "ETHUSDT", MarginMode: "isolated", Qty: 1, EntryPrice: 100, MarkPrice: 110, Leverage: 10, InitialBalance: 5, UnrealizedPnl: 10},
		}},
	}
	b, err := ComputeDisplay(info)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.PositionDisplay) != 2 || b.PositionDisplay[0] != nil || b.PositionDisplay[1] == nil {
		t.Fatalf("mixed position display=%+v; only the isolated row must have display equity", b.PositionDisplay)
	}
	if got, want := *b.PositionDisplay[1], 25.0; got != want {
		t.Fatalf("isolated display equity=%v want %v", got, want)
	}
}
