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
}

func TestPortfolioSnapshotJSONRejectsUnknownLegacySpotWalletFields(t *testing.T) {
	for _, tc := range legacySpotWalletJSONCases() {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"futures":{},"spot":` + tc.wallet + `}`
			if _, err := unmarshalPortfolioSnapshotJSON([]byte(raw), "legacy snapshot"); err == nil {
				t.Fatal("persisted legacy Spot fields were discarded into an apparently valid wallet")
			}
		})
	}
}

func TestPortfolioReconciliationJSONRejectsUnknownLegacySpotWalletFields(t *testing.T) {
	for _, tc := range legacySpotWalletJSONCases() {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"exchange_snapshot":{"spot":` + tc.wallet + `},` +
				`"local_snapshot":{"spot":{"assets":[]}},"field_diffs":[],"advisory_diffs":[]}`
			if _, err := unmarshalReconciliationPortfolioDiffJSON([]byte(raw), "portfolio reconciliation"); err == nil {
				t.Fatal("Portfolio reconciliation discarded persisted legacy Spot fields")
			}
		})
	}
}

func TestVenueReconciliationJSONRejectsUnknownLegacySpotWalletFields(t *testing.T) {
	for _, tc := range legacySpotWalletJSONCases() {
		t.Run(tc.name, func(t *testing.T) {
			raw := `[{"exchange_snapshot":{"spot":` + tc.wallet + `},` +
				`"local_snapshot":{"spot":{"assets":[]}},"field_diffs":[],"advisory_diffs":[]}]`
			if _, err := unmarshalReconciliationVenueDiffJSON([]byte(raw), "Venue reconciliation"); err == nil {
				t.Fatal("Venue reconciliation discarded persisted legacy Spot fields")
			}
		})
	}
}

func TestPersistedPortfolioJSONRequiresExactlyOneDocument(t *testing.T) {
	for _, raw := range []string{
		`{"futures":{},"spot":{"assets":[]}} {"futures":{},"spot":{"assets":[]}}`,
		`{"futures":{},"spot":{"assets":[]}} trailing`,
	} {
		if _, err := unmarshalPortfolioSnapshotJSON([]byte(raw), "portfolio snapshot"); err == nil {
			t.Fatalf("persisted JSON with trailing document/data was accepted: %q", raw)
		}
	}
}

func TestStrictPersistedJSONPreservesCurrentEmptyShapes(t *testing.T) {
	for _, raw := range []string{
		`{}`,
		`{"futures":{},"spot":{"assets":null}}`,
	} {
		if _, err := unmarshalPortfolioSnapshotJSON([]byte(raw), "empty portfolio snapshot"); err != nil {
			t.Fatalf("current empty Portfolio shape %s: %v", raw, err)
		}
	}
	if _, err := unmarshalReconciliationPortfolioDiffJSON([]byte(`{}`), "empty portfolio reconciliation"); err != nil {
		t.Fatalf("current empty Portfolio reconciliation: %v", err)
	}
	if _, err := unmarshalReconciliationVenueDiffJSON([]byte(`[]`), "empty Venue reconciliation"); err != nil {
		t.Fatalf("current empty Venue reconciliation: %v", err)
	}
}

func legacySpotWalletJSONCases() []struct {
	name   string
	wallet string
} {
	return []struct {
		name   string
		wallet string
	}{
		{
			name:   "wallet-level balances collapse to empty assets",
			wallet: `{"free":1,"locked":0,"assets":[]}`,
		},
		{
			name: "hybrid canonical and legacy asset fields",
			wallet: `{"free":1,"locked":0,"assets":[{` +
				`"asset":"BTC","free_decimal":"1","locked_decimal":"0","symbol":"BTC","qty":1}]}`,
		},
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
