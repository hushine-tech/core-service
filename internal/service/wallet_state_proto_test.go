package service

import (
	"math"
	"math/big"
	"testing"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestSpotWalletProtoUsesCanonicalExactFieldsOnly(t *testing.T) {
	walletFields := (&portfoliov1.SpotWallet{}).ProtoReflect().Descriptor().Fields()
	assetFields := (&portfoliov1.SpotAsset{}).ProtoReflect().Descriptor().Fields()

	assertSpotProtoFields(t, walletFields, map[protoreflect.Name]protoreflect.FieldNumber{
		"assets": 1,
	})
	assertSpotProtoFields(t, assetFields, map[protoreflect.Name]protoreflect.FieldNumber{
		"asset": 1, "free_decimal": 2, "locked_decimal": 3,
		"avg_entry_price_decimal": 4, "price_decimal": 5,
	})

	assets := walletFields.ByName("assets")
	if assets.Kind() != protoreflect.MessageKind || assets.Cardinality() != protoreflect.Repeated ||
		assets.Message().FullName() != "portfolio.v1.SpotAsset" || assets.HasPresence() || assets.HasOptionalKeyword() {
		t.Fatalf("SpotWallet.assets descriptor = kind=%s cardinality=%s message=%v presence=%t optional=%t",
			assets.Kind(), assets.Cardinality(), assets.Message().FullName(), assets.HasPresence(), assets.HasOptionalKeyword())
	}
	for _, name := range []protoreflect.Name{"asset", "free_decimal", "locked_decimal", "avg_entry_price_decimal", "price_decimal"} {
		field := assetFields.ByName(name)
		if field.Kind() != protoreflect.StringKind || field.Cardinality() != protoreflect.Optional {
			t.Errorf("SpotAsset.%s = kind=%s cardinality=%s, want optional-cardinality string", name, field.Kind(), field.Cardinality())
		}
		wantPresence := name == "price_decimal"
		if field.HasPresence() != wantPresence || field.HasOptionalKeyword() != wantPresence {
			t.Errorf("SpotAsset.%s presence/optional = %t/%t, want %t/%t",
				name, field.HasPresence(), field.HasOptionalKeyword(), wantPresence, wantPresence)
		}
	}
}

func TestFuturesPositionSideProtoContract(t *testing.T) {
	wantEnum := protoreflect.FullName("portfolio.v1.FuturesPositionSide")
	for _, message := range []protoreflect.MessageDescriptor{
		(&portfoliov1.PositionEntry{}).ProtoReflect().Descriptor(),
		(&portfoliov1.FuturesPosition{}).ProtoReflect().Descriptor(),
		(&portfoliov1.FundingPositionLegFact{}).ProtoReflect().Descriptor(),
	} {
		field := message.Fields().ByName("position_side")
		if field == nil || field.Kind() != protoreflect.EnumKind || field.Enum().FullName() != wantEnum {
			t.Errorf("%s.position_side = %v, want enum %s", message.FullName(), field, wantEnum)
		}
	}

	position := (&portfoliov1.FuturesPosition{}).ProtoReflect().Descriptor()
	if field := position.Fields().ByName("direction"); field != nil {
		t.Errorf("FuturesPosition.direction must not exist, got field %d", field.Number())
	}
	if position.ReservedRanges().Has(2) == false {
		t.Error("FuturesPosition must reserve field number 2")
	}
	if !position.ReservedNames().Has("direction") {
		t.Error("FuturesPosition must reserve field name direction")
	}
}

func assertSpotProtoFields(t *testing.T, fields protoreflect.FieldDescriptors, want map[protoreflect.Name]protoreflect.FieldNumber) {
	t.Helper()
	if fields.Len() != len(want) {
		t.Fatalf("fields = %d, want exactly %d canonical fields", fields.Len(), len(want))
	}
	for name, number := range want {
		field := fields.ByName(name)
		if field == nil || field.Number() != number {
			t.Errorf("field %s = %v, want number %d", name, field, number)
		}
	}
}

func TestToProtoPortfolioWalletState_liveDisplayMetrics(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Environment:      domain.EnvironmentLive,
		TotalValue:       9040,
		WalletBalance:    8910,
		AvailableBalance: 8000,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "USDT", FreeDecimal: "100", LockedDecimal: "10",
		}}},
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
	w, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatal(err)
	}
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

func TestFuturesWalletProtoRoundTripsPersistentIncomeCursor(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Futures: domain.FuturesWallet{LastAppliedIncomeEntryID: 117},
	}
	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatalf("map persistent Income cursor to proto: %v", err)
	}
	if got := wallet.GetFutures().GetLastAppliedIncomeEntryId(); got != 117 {
		t.Fatalf("proto last_applied_income_entry_id = %d, want 117", got)
	}
	decoded, err := fromProtoFuturesWallet(wallet.GetFutures())
	if err != nil {
		t.Fatal(err)
	}
	if got := decoded.LastAppliedIncomeEntryID; got != 117 {
		t.Fatalf("domain last_applied_income_entry_id after round trip = %d, want 117", got)
	}
}

func TestFuturesWalletProtoRoundTripsOrderLifecycleCheckpoints(t *testing.T) {
	info := domain.OnlinePortfolioInfo{
		Futures: domain.FuturesWallet{OrderCheckpoints: []domain.FuturesOrderCheckpoint{
			{OrderID: "futures-terminal-1", ExecutedQtyDecimal: "1.250000000000000001", Terminal: true},
			{OrderID: "futures-open-2", ExecutedQtyDecimal: "0.2", Terminal: false},
		}},
	}
	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatalf("map order lifecycle checkpoints to proto: %v", err)
	}
	checkpoints := wallet.GetFutures().GetOrderCheckpoints()
	if len(checkpoints) != 2 || checkpoints[0].GetOrderId() != "futures-terminal-1" ||
		checkpoints[0].GetExecutedQtyDecimal() != "1.250000000000000001" || !checkpoints[0].GetTerminal() {
		t.Fatalf("proto order checkpoints = %+v", checkpoints)
	}
	decoded, err := fromProtoFuturesWallet(wallet.GetFutures())
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.OrderCheckpoints) != 2 || decoded.OrderCheckpoints[1].OrderID != "futures-open-2" ||
		decoded.OrderCheckpoints[1].ExecutedQtyDecimal != "0.2" || decoded.OrderCheckpoints[1].Terminal {
		t.Fatalf("domain order checkpoints after round trip = %+v", decoded.OrderCheckpoints)
	}
}

func TestFuturesPositionProtoRoundTripsExactSignedQuantity(t *testing.T) {
	info := domain.OnlinePortfolioInfo{Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{{
		VenueID: 44, Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross",
		PositionQty: 0.5, SignedQtyDecimal: "0.500000000000000001",
	}}}}
	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatal(err)
	}
	if got := wallet.GetFutures().GetPositions()[0].GetSignedQtyDecimal(); got != "0.500000000000000001" {
		t.Fatalf("proto signed_qty_decimal = %q", got)
	}
	decoded, err := fromProtoFuturesWallet(wallet.GetFutures())
	if err != nil {
		t.Fatal(err)
	}
	if got := decoded.Positions[0].SignedQtyDecimal; got != "0.500000000000000001" {
		t.Fatalf("domain signed quantity after round trip = %q", got)
	}
	if got := wallet.GetFutures().GetPositions()[0].GetVenueId(); got != 44 {
		t.Fatalf("proto venue_id = %d", got)
	}
	if got := decoded.Positions[0].VenueID; got != 44 {
		t.Fatalf("domain venue_id after round trip = %d", got)
	}
}

func TestWalletStateProtoRoundTripsIsolatedMarginBasis(t *testing.T) {
	basis := 100.25
	info := domain.OnlinePortfolioInfo{Futures: domain.FuturesWallet{Positions: []domain.FuturesPosition{{
		Symbol: "ETHUSDT", PositionSide: "BOTH", MarginMode: "isolated",
		PositionQty: 1, IsolatedMarginBasis: &basis,
	}}}}
	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatal(err)
	}
	if got := wallet.GetFutures().GetPositions()[0].GetIsolatedMarginBasis(); got != 100.25 {
		t.Fatalf("proto isolated_margin_basis = %v, want 100.25", got)
	}
	decoded, err := fromProtoFuturesWallet(wallet.GetFutures())
	if err != nil {
		t.Fatal(err)
	}
	if got := decoded.Positions[0].IsolatedMarginBasis; got == nil || *got != 100.25 {
		t.Fatalf("domain isolated_margin_basis after round trip = %v, want 100.25", got)
	}
}

func TestWalletStateProtoPreservesIsolatedMarginBasisPresence(t *testing.T) {
	zero := 0.0
	for _, tc := range []struct {
		name    string
		input   *portfoliov1.FuturesPosition
		present bool
	}{
		{
			name: "absent",
			input: &portfoliov1.FuturesPosition{
				Symbol: "ETHUSDT", PositionSide: portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH,
				MarginMode: "isolated", PositionQty: 1,
			},
			present: false,
		},
		{
			name: "present zero",
			input: &portfoliov1.FuturesPosition{
				Symbol: "ETHUSDT", PositionSide: portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH,
				MarginMode: "isolated", PositionQty: 1, IsolatedMarginBasis: &zero,
			},
			present: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoded, err := fromProtoFuturesWallet(&portfoliov1.FuturesWallet{Positions: []*portfoliov1.FuturesPosition{tc.input}})
			if err != nil {
				t.Fatal(err)
			}
			wallet, err := toProtoPortfolioWalletState(domain.OnlinePortfolioInfo{Futures: decoded})
			if err != nil {
				t.Fatal(err)
			}
			got := wallet.GetFutures().GetPositions()[0].IsolatedMarginBasis
			if (got != nil) != tc.present {
				t.Fatalf("isolated_margin_basis presence = %t, want %t", got != nil, tc.present)
			}
			if got != nil && *got != 0.0 {
				t.Fatalf("isolated_margin_basis = %v, want 0", *got)
			}
		})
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

	w, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatal(err)
	}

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
				FreeDecimal:   "1000.00000000",
				LockedDecimal: "0.00000000",
			},
			{
				Asset:         "BTC",
				FreeDecimal:   "0.25000000",
				LockedDecimal: "0.01000000",
			},
		}},
	}

	wallet, err := toProtoPortfolioWalletState(info)
	if err != nil {
		t.Fatal(err)
	}
	spot := wallet.GetSpot()
	if len(spot.GetAssets()) != 2 {
		t.Fatalf("assets = %d, want 2", len(spot.GetAssets()))
	}
	btc := spot.GetAssets()[1]
	if btc.GetAsset() != "BTC" || btc.GetFreeDecimal() != "0.25000000" || btc.GetLockedDecimal() != "0.01000000" {
		t.Fatalf("canonical BTC asset = %+v", btc)
	}
}

func TestFromProtoSpotWalletReadsCanonicalExactAssets(t *testing.T) {
	price := "50000"
	wallet, err := fromProtoSpotWallet(&portfoliov1.SpotWallet{
		Assets: []*portfoliov1.SpotAsset{{
			Asset: "BTC", FreeDecimal: "0.01", LockedDecimal: "0.001", PriceDecimal: &price,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(wallet.Assets) != 1 || wallet.Assets[0].Asset != "BTC" || wallet.Assets[0].FreeDecimal != "0.01" ||
		wallet.Assets[0].PriceDecimal == nil || *wallet.Assets[0].PriceDecimal != price {
		t.Fatalf("canonical exact wallet = %+v", wallet)
	}
}

func TestSpotPortfolioSnapshotUsesCanonicalAssetsWithoutDuplicateUSDT(
	t *testing.T,
) {
	price := "50000"
	info := domain.OnlinePortfolioInfo{
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
			{
				Asset:         "USDT",
				FreeDecimal:   "100.00000000",
				LockedDecimal: "5.00000000",
			},
			{
				Asset:         "BTC",
				FreeDecimal:   "0.20000000",
				LockedDecimal: "0.10000000",
				PriceDecimal:  &price,
			},
		}},
	}
	snapshot, err := spotPortfolioSnapshotFromOnlineInfoForVenue(
		info,
		domain.Portfolio{PortfolioID: 9, UserID: 7},
		domain.Venue{
			VenueID:     11,
			Exchange:    domain.ExchangeBinance,
			Environment: domain.EnvironmentBacktest,
			Market:      domain.MarketSpot,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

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
	price := "50000"
	wallet := domain.SpotWallet{Assets: []domain.SpotAsset{
		{Asset: "USDT", FreeDecimal: "100", LockedDecimal: "5"},
		{Asset: "BTC", FreeDecimal: "0.2", LockedDecimal: "0.1", PriceDecimal: &price},
	}}

	got, err := spotWalletBootstrapValue(wallet)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(got-15_105) > 1e-9 {
		t.Fatalf("spotWalletBootstrapValue() = %v, want 15105", got)
	}
	info, err := spotOnlyBacktestVenueInfo(domain.OnlinePortfolioInfo{
		Spot: wallet,
	})
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(info.TotalValue-15_105) > 1e-9 ||
		math.Abs(info.WalletBalance-15_105) > 1e-9 ||
		info.AvailableBalance != 100 {
		t.Fatalf("spotOnlyBacktestVenueInfo() = %+v", info)
	}
}

func TestFiniteSpotDecimalTextPreservesIntegerTrailingZeros(t *testing.T) {
	value, ok := new(big.Rat).SetString("1000")
	if !ok {
		t.Fatal("failed to build exact test decimal")
	}
	got, err := finiteSpotDecimalText(value)
	if err != nil {
		t.Fatal(err)
	}
	if got != "1000" {
		t.Fatalf("finiteSpotDecimalText(1000) = %q, want 1000", got)
	}
}

func TestSpotWalletCalculationsRejectInvalidExactDecimal(t *testing.T) {
	wallet := domain.SpotWallet{Assets: []domain.SpotAsset{{
		Asset: "USDT", FreeDecimal: "invalid", LockedDecimal: "0",
	}}}
	if _, err := spotWalletBootstrapValue(wallet); err == nil {
		t.Fatal("invalid exact Spot wallet was silently valued")
	}
	if _, err := toProtoPortfolioWalletState(domain.OnlinePortfolioInfo{Spot: wallet}); err == nil {
		t.Fatal("invalid exact Spot wallet was silently mapped to protobuf")
	}
}
