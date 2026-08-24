package domain

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestSpotWalletAcceptsCanonicalAssetsOnly(t *testing.T) {
	wallet := SpotWallet{Assets: []SpotAsset{{
		Asset:         "BTC",
		FreeDecimal:   "1.25",
		LockedDecimal: "0.10",
	}}}

	encoded, err := json.Marshal(wallet)
	if err != nil {
		t.Fatalf("canonical exact-only wallet must validate without display-number conflicts: %v", err)
	}

	var decoded SpotWallet
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("canonical exact-only wallet must round trip: %v", err)
	}
	if len(decoded.Assets) != 1 || decoded.Assets[0].Asset != "BTC" ||
		decoded.Assets[0].FreeDecimal != "1.25" || decoded.Assets[0].LockedDecimal != "0.10" {
		t.Fatalf("canonical exact-only wallet = %#v", decoded)
	}
}

func TestSpotWalletDomainShapeContainsNoLegacyAliasesOrDisplayBalances(t *testing.T) {
	walletType := reflect.TypeOf(SpotWallet{})
	assetType := reflect.TypeOf(SpotAsset{})

	for _, field := range []string{"Free", "Locked"} {
		if _, exists := walletType.FieldByName(field); exists {
			t.Errorf("SpotWallet still exposes legacy wallet-level %s", field)
		}
	}
	for _, field := range []string{"Symbol", "Qty", "Free", "Locked"} {
		if _, exists := assetType.FieldByName(field); exists {
			t.Errorf("SpotAsset still exposes parallel legacy/display field %s", field)
		}
	}
	for _, field := range []string{"Asset", "FreeDecimal", "LockedDecimal"} {
		if _, exists := assetType.FieldByName(field); !exists {
			t.Errorf("SpotAsset lost canonical field %s", field)
		}
	}
}

func TestSpotWalletRejectsLegacyJSONAliases(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{name: "wallet free", raw: `{"free": 1, "assets": [{"asset": "USDT", "free_decimal": "1", "locked_decimal": "0"}]}`},
		{name: "wallet locked", raw: `{"locked": 1, "assets": [{"asset": "USDT", "free_decimal": "0", "locked_decimal": "1"}]}`},
		{name: "asset symbol", raw: `{"assets": [{"symbol": "BTC", "free_decimal": "1", "locked_decimal": "0"}]}`},
		{name: "asset qty", raw: `{"assets": [{"asset": "BTC", "qty": 1, "free_decimal": "1", "locked_decimal": "0"}]}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var wallet SpotWallet
			if err := json.Unmarshal([]byte(tc.raw), &wallet); err == nil {
				t.Fatalf("legacy Spot alias was accepted: %s", tc.raw)
			}
		})
	}
}

func TestSpotWalletRejectsNormalizationAndDuplicateMergeCompatibility(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{
			name: "lowercase asset",
			raw:  `{"assets": [{"asset": "btc", "free_decimal": "1", "locked_decimal": "0"}]}`,
		},
		{
			name: "duplicate asset",
			raw:  `{"assets": [{"asset": "BTC", "free_decimal": "1", "locked_decimal": "0"}, {"asset": "BTC", "free_decimal": "1", "locked_decimal": "0"}]}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var wallet SpotWallet
			if err := json.Unmarshal([]byte(tc.raw), &wallet); err == nil {
				t.Fatalf("non-canonical asset compatibility was accepted: %s", tc.raw)
			}
		})
	}
}
