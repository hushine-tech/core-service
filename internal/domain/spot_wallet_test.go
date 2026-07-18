package domain

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestSpotWalletReadsLegacyAndWritesCanonicalAssets(t *testing.T) {
	raw := []byte(`{"free":100,"locked":2,"assets":[{"symbol":"BTC","qty":0.25,"locked":0.01}]}`)
	var wallet SpotWallet
	if err := json.Unmarshal(raw, &wallet); err != nil {
		t.Fatal(err)
	}
	got := spotAssetMap(wallet.Assets)
	if got["USDT"].Free != 100 || got["USDT"].Locked != 2 || got["BTC"].Free != 0.25 {
		t.Fatalf("canonical assets = %#v", got)
	}

	encoded, err := json.Marshal(wallet)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range [][]byte{[]byte(`"symbol"`), []byte(`"qty"`), []byte(`"free":100,"locked":2,"assets"`)} {
		if bytes.Contains(encoded, forbidden) {
			t.Fatalf("legacy fields leaked into canonical JSON: %s", encoded)
		}
	}
	if !bytes.Contains(encoded, []byte(`"asset":"USDT"`)) || !bytes.Contains(encoded, []byte(`"asset":"BTC"`)) {
		t.Fatalf("canonical asset codes missing from JSON: %s", encoded)
	}
}

func TestSpotWalletRejectsConflictingCanonicalAndLegacyAsset(t *testing.T) {
	raw := []byte(`{"free":100,"assets":[{"asset":"USDT","free":99}]}`)
	var wallet SpotWallet
	if err := json.Unmarshal(raw, &wallet); err == nil {
		t.Fatal("expected conflicting USDT representations to fail")
	}
}

func TestSpotWalletRejectsConflictingAssetFields(t *testing.T) {
	raw := []byte(`{"assets":[{"asset":"BTC","free":0.25,"symbol":"ETH","qty":0.25}]}`)
	var wallet SpotWallet
	if err := json.Unmarshal(raw, &wallet); err == nil {
		t.Fatal("expected conflicting canonical and legacy asset fields to fail")
	}
}

func TestSpotWalletCanonicalDecimalFieldsRoundTrip(t *testing.T) {
	raw := []byte(`{"assets":[{"asset":"USDT","free":100.01,"locked":0,"free_decimal":"100.01000000","locked_decimal":"0.00000000"},{"asset":"BTC","free":0.25,"locked":0.01,"free_decimal":"0.25000000","locked_decimal":"0.01000000"}]}`)
	var wallet SpotWallet
	if err := json.Unmarshal(raw, &wallet); err != nil {
		t.Fatal(err)
	}
	got := spotAssetMap(wallet.Assets)
	if got["USDT"].FreeDecimal != "100.01000000" || got["BTC"].LockedDecimal != "0.01000000" {
		t.Fatalf("exact decimals = %#v", got)
	}
	encoded, err := json.Marshal(wallet)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(`"free_decimal":"100.01000000"`)) {
		t.Fatalf("exact decimal missing after round trip: %s", encoded)
	}
}

func TestSpotWalletRejectsDuplicateAssetWithConflictingExactDecimals(t *testing.T) {
	raw := []byte(`{"assets":[{"asset":"USDT","free":9007199254740992,"free_decimal":"9007199254740992.00000000"},{"asset":"USDT","free":9007199254740992,"free_decimal":"9007199254740993.00000000"}]}`)
	var wallet SpotWallet
	if err := json.Unmarshal(raw, &wallet); err == nil {
		t.Fatal("expected conflicting exact balances for one asset to fail")
	}
}

func TestSpotWalletTreatsBlankCanonicalAssetAsAbsent(t *testing.T) {
	wallet := SpotWallet{Assets: []SpotAsset{{
		Asset:  " ",
		Symbol: "BTC",
		Qty:    0.25,
	}}}
	encoded, err := json.Marshal(wallet)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(`"asset":"BTC","free":0.25`)) {
		t.Fatalf("legacy asset was not canonicalized: %s", encoded)
	}
}

func TestSpotWalletTreatsBlankLegacySymbolAsAbsent(t *testing.T) {
	wallet := SpotWallet{Assets: []SpotAsset{{
		Asset:  "BTC",
		Free:   0.25,
		Symbol: " ",
	}}}
	encoded, err := json.Marshal(wallet)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(`"asset":"BTC","free":0.25`)) {
		t.Fatalf("canonical asset was not preserved: %s", encoded)
	}
}

func spotAssetMap(assets []SpotAsset) map[string]SpotAsset {
	out := make(map[string]SpotAsset, len(assets))
	for _, asset := range assets {
		out[asset.Asset] = asset
	}
	return out
}
