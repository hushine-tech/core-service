package domain

import (
	"reflect"
	"testing"
)

type spotWalletValidator interface {
	Validate() error
}

func TestSpotWalletAcceptsCanonicalAssetsOnly(t *testing.T) {
	price := "50000.123456789012345678"
	wallet := SpotWallet{Assets: []SpotAsset{
		{
			Asset: "BTC", FreeDecimal: "1.25", LockedDecimal: "0.10",
			AvgEntryPriceDecimal: "49999.99", PriceDecimal: &price,
		},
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
		{
			name: "missing free decimal",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", LockedDecimal: "0",
			}}},
		},
		{
			name: "missing locked decimal",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "1",
			}}},
		},
		{
			name: "too many integer digits",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "123456789012345678901", LockedDecimal: "0",
			}}},
		},
		{
			name: "too many fractional digits",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "0.1234567890123456789", LockedDecimal: "0",
			}}},
		},
		{
			name: "invalid average entry price",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "1", LockedDecimal: "0", AvgEntryPriceDecimal: "-1",
			}}},
		},
		{
			name: "invalid current price",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC", FreeDecimal: "1", LockedDecimal: "0", PriceDecimal: stringPointerForSpotWalletTest("NaN"),
			}}},
		},
		{
			name: "asset code contains separator",
			wallet: SpotWallet{Assets: []SpotAsset{{
				Asset: "BTC-USDT", FreeDecimal: "1", LockedDecimal: "0",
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

func TestSpotDecimalValidateAndParserMatrix(t *testing.T) {
	valid := []string{
		"0",
		"000001.25",
		"1.230000",
		"12345678901234567890.123456789012345678",
	}
	for _, raw := range valid {
		t.Run("accept_"+raw, func(t *testing.T) {
			if _, err := ParseSpotDecimal(raw); err != nil {
				t.Fatalf("ParseSpotDecimal(%q): %v", raw, err)
			}
			wallet := SpotWallet{Assets: []SpotAsset{{
				Asset: "USDT", FreeDecimal: raw, LockedDecimal: "0",
			}}}
			if err := wallet.Validate(); err != nil {
				t.Fatalf("Validate() rejected %q: %v", raw, err)
			}
		})
	}

	invalid := []string{
		" 1",
		"1 ",
		"+1",
		".1",
		"1.",
		"1.2.3",
	}
	for _, raw := range invalid {
		t.Run("reject_"+raw, func(t *testing.T) {
			if _, err := ParseSpotDecimal(raw); err == nil {
				t.Fatalf("ParseSpotDecimal(%q) accepted invalid syntax", raw)
			}
			wallet := SpotWallet{Assets: []SpotAsset{{
				Asset: "USDT", FreeDecimal: raw, LockedDecimal: "0",
			}}}
			if err := wallet.Validate(); err == nil {
				t.Fatalf("Validate() accepted %q", raw)
			}
		})
	}
}

func TestSpotWalletOptionalPricePresence(t *testing.T) {
	wallet := SpotWallet{Assets: []SpotAsset{{
		Asset: "BTC", FreeDecimal: "1", LockedDecimal: "0", PriceDecimal: nil,
	}}}
	if err := wallet.Validate(); err != nil {
		t.Fatalf("nil optional price was rejected: %v", err)
	}

	blank := ""
	wallet.Assets[0].PriceDecimal = &blank
	if err := wallet.Validate(); err == nil {
		t.Fatal("present blank optional price was accepted")
	}
}

func stringPointerForSpotWalletTest(value string) *string {
	return &value
}

func requireSpotWalletValidator(t *testing.T, wallet SpotWallet) spotWalletValidator {
	t.Helper()
	validator, ok := any(&wallet).(spotWalletValidator)
	if !ok {
		t.Fatal("SpotWallet is missing the canonical Validate() contract")
	}
	return validator
}
