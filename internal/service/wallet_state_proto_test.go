package service

import (
	"math"
	"testing"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestToProtoPortfolioWalletState_liveDisplayMetrics(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment:      domain.EnvironmentLive,
		TotalValue:       9040,
		WalletBalance:    8910,
		AvailableBalance: 8000,
		Spot:             domain.SpotWallet{Free: 100, Locked: 10},
		Futures: domain.FuturesWallet{
			WalletBalance:           8910,
			TotalMarginBalance:      8930,
			TotalUnrealizedPnl:      20,
			MultiAssetsMode:         true,
			PortfolioMargin:         false,
			DisplayWalletBalanceUsd: 10761.5682,
			DisplayMarginBalanceUsd: 10781.5682,
			DisplayUnrealizedPnlUsd: 20,
		},
	}
	w := toProtoPortfolioWalletState(info)
	if w.GetSpotEstimatedValue() != 110 {
		t.Fatalf("spot %v", w.GetSpotEstimatedValue())
	}
	if w.GetFuturesPositionEquity() != 8930 {
		t.Fatalf("futures %v", w.GetFuturesPositionEquity())
	}
	if !w.GetMetricsAuthoritative() {
		t.Fatal("want authoritative")
	}
	if w.GetFutures().GetMarginBalance() != 8930 {
		t.Fatalf("margin_balance %v", w.GetFutures().GetMarginBalance())
	}
	if w.GetFutures().GetUnrealizedPnl() != 20 {
		t.Fatalf("unrealized_pnl %v", w.GetFutures().GetUnrealizedPnl())
	}
	if w.GetFutures().GetDisplayWalletBalanceUsd() != 10761.5682 {
		t.Fatalf("display_wallet_balance_usd %v", w.GetFutures().GetDisplayWalletBalanceUsd())
	}
	if w.GetFutures().GetDisplayMarginBalanceUsd() != 10781.5682 {
		t.Fatalf("display_margin_balance_usd %v", w.GetFutures().GetDisplayMarginBalanceUsd())
	}
	if w.GetFutures().GetDisplayUnrealizedPnlUsd() != 20 {
		t.Fatalf("display_unrealized_pnl_usd %v", w.GetFutures().GetDisplayUnrealizedPnlUsd())
	}
	if !w.GetFutures().GetMultiAssetsMode() {
		t.Fatal("want multi_assets_mode")
	}
	if w.GetFutures().GetPortfolioMargin() {
		t.Fatal("want portfolio_margin=false")
	}
}

func TestToProtoPortfolioWalletState_DefaultsEmptyFuturesMarginMode(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentDemo,
		TotalValue:  5000,
		Futures: domain.FuturesWallet{
			WalletBalance:    5000,
			MarginBalance:    5000,
			PositionMode:     "",
			MarginMode:       "",
			AvailableBalance: 4990,
			Positions: []domain.FuturesPosition{
				{
					Symbol:       "ETHUSDT",
					PositionSide: "BOTH",
					PositionQty:  -0.021,
					Qty:          -0.021,
					EntryPrice:   2328.08,
					Leverage:     20,
					MarginMode:   "",
					MarginType:   "",
				},
			},
		},
	}

	w := toProtoPortfolioWalletState(info)

	if got := w.GetFutures().GetMarginMode(); got != "cross" {
		t.Fatalf("futures.margin_mode = %q, want cross", got)
	}
	if got := w.GetFutures().GetPositionMode(); got != "one_way" {
		t.Fatalf("futures.position_mode = %q, want one_way", got)
	}
	if len(w.GetFutures().GetPositions()) != 1 {
		t.Fatalf("positions = %d, want 1", len(w.GetFutures().GetPositions()))
	}
	if got := w.GetFutures().GetPositions()[0].GetMarginMode(); got != "cross" {
		t.Fatalf("position.margin_mode = %q, want cross", got)
	}
}

func TestToProtoPortfolioWalletStateWritesCanonicalSpotAssets(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment: domain.EnvironmentBacktest,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
			{
				Asset:         "USDT",
				Free:          1000,
				FreeDecimal:   "1000.00000000",
				LockedDecimal: "0.00000000",
			},
			{
				Asset:         "BTC",
				Free:          0.25,
				Locked:        0.01,
				FreeDecimal:   "0.25000000",
				LockedDecimal: "0.01000000",
			},
		}},
	}

	spot := toProtoPortfolioWalletState(info).GetSpot()
	if spot.GetFree() != 0 || spot.GetLocked() != 0 {
		t.Fatalf("deprecated wallet-level balances must be unset: %+v", spot)
	}
	if len(spot.GetAssets()) != 2 {
		t.Fatalf("assets = %d, want 2", len(spot.GetAssets()))
	}
	btc := spot.GetAssets()[1]
	if btc.GetAsset() != "BTC" || btc.GetFree() != 0.25 || btc.GetFreeDecimal() != "0.25000000" || btc.GetLockedDecimal() != "0.01000000" {
		t.Fatalf("canonical BTC asset = %+v", btc)
	}
	if btc.GetSymbol() != "" || btc.GetQty() != 0 {
		t.Fatalf("deprecated symbol/qty fields must be unset: %+v", btc)
	}
}

func TestFromProtoSpotWalletReadsLegacyAssetCode(t *testing.T) {
	wallet := fromProtoSpotWallet(&portfoliov1.SpotWallet{
		Free:   250,
		Locked: 2,
		Assets: []*portfoliov1.SpotAsset{{
			Symbol: "BTC",
			Qty:    0.01,
			Locked: 0.001,
		}},
	})
	if len(wallet.Assets) != 2 {
		t.Fatalf("assets = %+v, want BTC and USDT", wallet.Assets)
	}
	if wallet.Assets[0].Asset != "BTC" || wallet.Assets[0].Free != 0.01 || wallet.Assets[1].Asset != "USDT" || wallet.Assets[1].Free != 250 {
		t.Fatalf("canonical legacy wallet = %+v", wallet)
	}
}

func TestSpotPortfolioSnapshotUsesCanonicalAssetsWithoutDuplicateUSDT(
	t *testing.T,
) {
	price := 50_000.0
	info := domain.OnlinePortfolioInfo{
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
			{
				Asset:         "USDT",
				Free:          100,
				Locked:        5,
				FreeDecimal:   "100.00000000",
				LockedDecimal: "5.00000000",
			},
			{
				Asset:         "BTC",
				Free:          0.2,
				Locked:        0.1,
				FreeDecimal:   "0.20000000",
				LockedDecimal: "0.10000000",
				Price:         &price,
			},
		}},
	}
	snapshot := spotPortfolioSnapshotFromOnlineInfoForVenue(
		info,
		domain.Portfolio{PortfolioID: 9, UserID: 7},
		domain.Venue{
			VenueID:     11,
			Exchange:    domain.ExchangeBinance,
			Environment: domain.EnvironmentBacktest,
			Market:      domain.MarketSpot,
		},
	)

	if len(snapshot.Balances) != 2 {
		t.Fatalf("balances = %+v, want one USDT and one BTC balance", snapshot.Balances)
	}
	byAsset := make(map[string]adapter.BalanceEntry, len(snapshot.Balances))
	for _, balance := range snapshot.Balances {
		if _, duplicate := byAsset[balance.Asset]; duplicate {
			t.Fatalf("duplicate balance asset %q: %+v", balance.Asset, snapshot.Balances)
		}
		byAsset[balance.Asset] = balance
	}
	usdt := byAsset["USDT"]
	if usdt.AvailableBalance != 100 ||
		usdt.Locked != 5 ||
		usdt.WalletBalance != 105 ||
		usdt.ValueUSDT != 105 ||
		usdt.AvailableDecimal != "100.00000000" ||
		usdt.LockedDecimal != "5.00000000" {
		t.Fatalf("USDT balance = %+v", usdt)
	}
	btc := byAsset["BTC"]
	if btc.AvailableBalance != 0.2 ||
		btc.Locked != 0.1 ||
		math.Abs(btc.WalletBalance-0.3) > 1e-12 ||
		math.Abs(btc.ValueUSDT-15_000) > 1e-9 ||
		btc.AvailableDecimal != "0.20000000" ||
		btc.LockedDecimal != "0.10000000" {
		t.Fatalf("BTC balance = %+v", btc)
	}
	if math.Abs(snapshot.TotalValue-15_105) > 1e-9 ||
		snapshot.WalletBalance != 105 ||
		snapshot.AvailableBalance != 100 {
		t.Fatalf("snapshot totals = %+v", snapshot)
	}
}

func TestSpotWalletBootstrapValueUsesCanonicalFreeAndLocked(t *testing.T) {
	price := 50_000.0
	wallet := domain.SpotWallet{Assets: []domain.SpotAsset{
		{Asset: "USDT", Free: 100, Locked: 5},
		{Asset: "BTC", Free: 0.2, Locked: 0.1, Price: &price},
	}}

	if got := spotWalletBootstrapValue(wallet); math.Abs(got-15_105) > 1e-9 {
		t.Fatalf("spotWalletBootstrapValue() = %v, want 15105", got)
	}
	info := spotOnlyBacktestVenueInfo(domain.OnlinePortfolioInfo{
		Spot: wallet,
	})
	if math.Abs(info.TotalValue-15_105) > 1e-9 ||
		math.Abs(info.WalletBalance-15_105) > 1e-9 ||
		info.AvailableBalance != 100 {
		t.Fatalf("spotOnlyBacktestVenueInfo() = %+v", info)
	}
}
