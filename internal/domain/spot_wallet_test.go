package domain

import (
	"reflect"
	"testing"
)

type spotWalletValidator interface {
	Validate() error
}

func TestSpotWalletAcceptsCanonicalAssetsOnly(t *testing.T) {
	wallet := SpotWallet{Assets: []SpotAsset{
		{Asset: "BTC", FreeDecimal: "1.25", LockedDecimal: "0.10"},
		{Asset: "USDT", FreeDecimal: "100.00", LockedDecimal: "0"},
	}}

	validator := requireSpotWalletValidator(t, wallet)
	if err := validator.Validate(); err != nil {
		t.Fatalf("uppercase unique canonical wallet failed validation: %v", err)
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

func TestSpotWalletValidateRejectsNonCanonicalAssetsAndDecimals(t *testing.T) {
	tests := []struct {
		name   string
		wallet SpotWallet
	}{
		{
			name: "lowercase asset",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "btc", FreeDecimal: "1", LockedDecimal: "0",
			}}},
		},
		{
			name: "duplicate asset",
			wallet: SpotWallet{Assets: []SpotAsset{
				{Asset: "BTC", FreeDecimal: "1", LockedDecimal: "0"},
				{Asset: "BTC", FreeDecimal: "2", LockedDecimal: "0"},
			}},
		},
		{
			name: "negative balance",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "-0.01", LockedDecimal: "0",
			}}},
		},
		{
			name: "invalid decimal",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "1e3", LockedDecimal: "0",
			}}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			validator := requireSpotWalletValidator(t, tc.wallet)
			if err := validator.Validate(); err == nil {
				t.Fatalf("non-canonical Spot wallet passed validation: %#v", tc.wallet)
			}
		})
	}
}

func requireSpotWalletValidator(t *testing.T, wallet SpotWallet) spotWalletValidator {
	t.Helper()
	validator, ok := any(&wallet).(spotWalletValidator)
	if !ok {
		t.Fatal("SpotWallet is missing the canonical Validate() contract")
	}
	return validator
}
