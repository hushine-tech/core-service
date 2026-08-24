package repository

import (
	"reflect"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
)

func TestPortfolioSnapshotJSONRequiresValidCanonicalSpotWallet(t *testing.T) {
	price := "65543.210000000000000001"
	want := portfolioSnapshotJSON{
		Futures: domain.FuturesWallet{WalletBalance: 12.5},
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "BTC", FreeDecimal: "0.010000000000000001", LockedDecimal: "0",
			AvgEntryPriceDecimal: "60000.25", PriceDecimal: &price,
		}}},
	}

	raw, err := marshalPortfolioSnapshotJSON(want)
	if err != nil {
		t.Fatalf("marshal canonical Spot wallet: %v", err)
	}
	got, err := unmarshalPortfolioSnapshotJSON(raw, "test snapshot")
	if err != nil {
		t.Fatalf("unmarshal canonical Spot wallet: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}

	invalid := portfolioSnapshotJSON{Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
		Asset: "btc", FreeDecimal: "1", LockedDecimal: "0",
	}}}}
	if _, err := marshalPortfolioSnapshotJSON(invalid); err == nil {
		t.Fatal("invalid Spot wallet was marshaled")
	}

	legacy := []byte(`{"futures":{},"spot":{"assets":[{"asset":"BTC","free":1,"locked":0}]}}`)
	if _, err := unmarshalPortfolioSnapshotJSON(legacy, "legacy snapshot"); err == nil {
		t.Fatal("legacy Spot wallet JSON was accepted")
	}
}

func TestReconciliationJSONRequiresValidCanonicalSpotWallets(t *testing.T) {
	valid := domain.OnlinePortfolioInfo{Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
		Asset: "USDT", FreeDecimal: "1", LockedDecimal: "0",
	}}}}
	invalid := domain.OnlinePortfolioInfo{Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
		Asset: "USDT", FreeDecimal: "invalid", LockedDecimal: "0",
	}}}}

	run := domain.ReconciliationRun{
		ExchangeSnapshot: valid,
		LocalSnapshot:    valid,
		VenueDiffs: []domain.VenueReconciliationDiff{{
			ExchangeSnapshot: valid,
			LocalSnapshot:    invalid,
		}},
	}
	if err := validateReconciliationSpotSnapshots(run); err == nil {
		t.Fatal("invalid Venue reconciliation Spot wallet was accepted")
	}

	run.VenueDiffs[0].LocalSnapshot = valid
	run.ExchangeSnapshot = invalid
	if err := validateReconciliationSpotSnapshots(run); err == nil {
		t.Fatal("invalid Portfolio reconciliation Spot wallet was accepted")
	}

	run.ExchangeSnapshot = valid
	if err := validateReconciliationSpotSnapshots(run); err != nil {
		t.Fatalf("valid reconciliation Spot wallets: %v", err)
	}
}
