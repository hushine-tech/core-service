package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

const spotQuoteAssetUSDT = "USDT"

type spotWalletJSON struct {
	Free   *float64        `json:"free"`
	Locked *float64        `json:"locked"`
	Assets []spotAssetJSON `json:"assets"`
}

type spotAssetJSON struct {
	Symbol        *string  `json:"symbol"`
	Qty           *float64 `json:"qty"`
	Asset         *string  `json:"asset"`
	Free          *float64 `json:"free"`
	Locked        *float64 `json:"locked"`
	FreeDecimal   *string  `json:"free_decimal"`
	LockedDecimal *string  `json:"locked_decimal"`
	AvgEntryPrice float64  `json:"avg_entry_price,omitempty"`
	Price         *float64 `json:"price,omitempty"`
}

type canonicalSpotWalletJSON struct {
	Assets []canonicalSpotAssetJSON `json:"assets"`
}

type canonicalSpotAssetJSON struct {
	Asset         string   `json:"asset"`
	Free          float64  `json:"free"`
	Locked        float64  `json:"locked"`
	FreeDecimal   string   `json:"free_decimal,omitempty"`
	LockedDecimal string   `json:"locked_decimal,omitempty"`
	AvgEntryPrice float64  `json:"avg_entry_price,omitempty"`
	Price         *float64 `json:"price,omitempty"`
}

// UnmarshalJSON accepts both the historical wallet-level USDT plus symbol/qty
// representation and the canonical Binance asset representation.
func (w *SpotWallet) UnmarshalJSON(data []byte) error {
	var raw spotWalletJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	assets := make([]SpotAsset, 0, len(raw.Assets)+1)
	index := make(map[string]int, len(raw.Assets)+1)
	for i, item := range raw.Assets {
		asset, err := spotAssetFromJSON(item)
		if err != nil {
			return fmt.Errorf("spot asset %d: %w", i, err)
		}
		if err := appendCanonicalSpotAsset(&assets, index, asset); err != nil {
			return err
		}
	}

	if raw.Free != nil || raw.Locked != nil {
		legacyUSDT := SpotAsset{Asset: spotQuoteAssetUSDT, Symbol: spotQuoteAssetUSDT}
		if raw.Free != nil {
			legacyUSDT.Free = *raw.Free
			legacyUSDT.Qty = *raw.Free
		}
		if raw.Locked != nil {
			legacyUSDT.Locked = *raw.Locked
		}
		if existingIndex, ok := index[spotQuoteAssetUSDT]; ok {
			existing := assets[existingIndex]
			if raw.Free != nil && existing.Free != *raw.Free {
				return fmt.Errorf("conflicting canonical and legacy USDT free balances")
			}
			if raw.Locked != nil && existing.Locked != *raw.Locked {
				return fmt.Errorf("conflicting canonical and legacy USDT locked balances")
			}
		} else if err := appendCanonicalSpotAsset(&assets, index, legacyUSDT); err != nil {
			return err
		}
	}

	canonical := SpotWallet{Assets: assets}
	canonical.syncLegacyFields()
	*w = canonical
	return nil
}

// MarshalJSON emits only canonical Binance asset codes and never writes the
// historical symbol/qty or wallet-level USDT fields.
func (w SpotWallet) MarshalJSON() ([]byte, error) {
	canonical, err := w.Canonicalized()
	if err != nil {
		return nil, err
	}
	out := canonicalSpotWalletJSON{Assets: make([]canonicalSpotAssetJSON, 0, len(canonical.Assets))}
	for _, asset := range canonical.Assets {
		out.Assets = append(out.Assets, canonicalSpotAssetJSON{
			Asset:         asset.Asset,
			Free:          asset.Free,
			Locked:        asset.Locked,
			FreeDecimal:   asset.FreeDecimal,
			LockedDecimal: asset.LockedDecimal,
			AvgEntryPrice: asset.AvgEntryPrice,
			Price:         asset.Price,
		})
	}
	return json.Marshal(out)
}

// Canonicalized returns a defensive canonical copy while keeping legacy Go
// fields synchronized for rolling in-process consumers.
func (w SpotWallet) Canonicalized() (SpotWallet, error) {
	assets := make([]SpotAsset, 0, len(w.Assets)+1)
	index := make(map[string]int, len(w.Assets)+1)
	for i, source := range w.Assets {
		asset, err := canonicalSpotAsset(source)
		if err != nil {
			return SpotWallet{}, fmt.Errorf("spot asset %d: %w", i, err)
		}
		if err := appendCanonicalSpotAsset(&assets, index, asset); err != nil {
			return SpotWallet{}, err
		}
	}
	if w.Free != 0 || w.Locked != 0 {
		legacyUSDT := SpotAsset{
			Asset:  spotQuoteAssetUSDT,
			Free:   w.Free,
			Locked: w.Locked,
			Symbol: spotQuoteAssetUSDT,
			Qty:    w.Free,
		}
		if existingIndex, ok := index[spotQuoteAssetUSDT]; ok {
			existing := assets[existingIndex]
			if existing.Free != w.Free || existing.Locked != w.Locked {
				return SpotWallet{}, fmt.Errorf("conflicting canonical and legacy USDT balances")
			}
		} else if err := appendCanonicalSpotAsset(&assets, index, legacyUSDT); err != nil {
			return SpotWallet{}, err
		}
	}
	canonical := SpotWallet{Assets: assets}
	canonical.syncLegacyFields()
	return canonical, nil
}

func (w *SpotWallet) syncLegacyFields() {
	for i := range w.Assets {
		w.Assets[i].Symbol = w.Assets[i].Asset
		w.Assets[i].Qty = w.Assets[i].Free
		if w.Assets[i].Asset == spotQuoteAssetUSDT {
			w.Free = w.Assets[i].Free
			w.Locked = w.Assets[i].Locked
		}
	}
}

func canonicalSpotAsset(source SpotAsset) (SpotAsset, error) {
	canonicalCode := strings.ToUpper(strings.TrimSpace(source.Asset))
	legacyCode := strings.ToUpper(strings.TrimSpace(source.Symbol))
	if canonicalCode != "" && legacyCode != "" && canonicalCode != legacyCode {
		return SpotAsset{}, fmt.Errorf("conflicting asset %q and legacy symbol %q", canonicalCode, legacyCode)
	}
	assetCode := canonicalCode
	if assetCode == "" {
		assetCode = legacyCode
	}
	if assetCode == "" {
		return SpotAsset{}, fmt.Errorf("asset is required")
	}
	free := source.Free
	if canonicalCode == "" {
		free = source.Qty
	} else if legacyCode != "" && source.Free != source.Qty {
		return SpotAsset{}, fmt.Errorf("conflicting free and legacy qty for %s", assetCode)
	}
	if free < 0 || source.Locked < 0 || math.IsNaN(free) || math.IsInf(free, 0) || math.IsNaN(source.Locked) || math.IsInf(source.Locked, 0) {
		return SpotAsset{}, fmt.Errorf("asset %s has invalid balance", assetCode)
	}
	if err := validateDisplayAgainstDecimal("free", free, source.FreeDecimal); err != nil {
		return SpotAsset{}, fmt.Errorf("asset %s: %w", assetCode, err)
	}
	if err := validateDisplayAgainstDecimal("locked", source.Locked, source.LockedDecimal); err != nil {
		return SpotAsset{}, fmt.Errorf("asset %s: %w", assetCode, err)
	}
	return SpotAsset{
		Asset:         assetCode,
		Free:          free,
		Locked:        source.Locked,
		FreeDecimal:   strings.TrimSpace(source.FreeDecimal),
		LockedDecimal: strings.TrimSpace(source.LockedDecimal),
		AvgEntryPrice: source.AvgEntryPrice,
		Price:         source.Price,
		Symbol:        assetCode,
		Qty:           free,
	}, nil
}

func spotAssetFromJSON(raw spotAssetJSON) (SpotAsset, error) {
	canonicalCode := ""
	legacyCode := ""
	if raw.Asset != nil {
		canonicalCode = strings.ToUpper(strings.TrimSpace(*raw.Asset))
	}
	if raw.Symbol != nil {
		legacyCode = strings.ToUpper(strings.TrimSpace(*raw.Symbol))
	}
	if canonicalCode != "" && legacyCode != "" && canonicalCode != legacyCode {
		return SpotAsset{}, fmt.Errorf("conflicting asset %q and legacy symbol %q", canonicalCode, legacyCode)
	}
	assetCode := canonicalCode
	if assetCode == "" {
		assetCode = legacyCode
	}
	if assetCode == "" {
		return SpotAsset{}, fmt.Errorf("asset is required")
	}

	free := 0.0
	if raw.Free != nil {
		free = *raw.Free
	}
	if raw.Qty != nil {
		if raw.Free != nil && *raw.Free != *raw.Qty {
			return SpotAsset{}, fmt.Errorf("conflicting free and legacy qty for %s", assetCode)
		}
		free = *raw.Qty
	}
	freeDecimal := stringValue(raw.FreeDecimal)
	if raw.Free == nil && raw.Qty == nil && freeDecimal != "" {
		parsed, err := parseSpotDecimal(freeDecimal)
		if err != nil {
			return SpotAsset{}, fmt.Errorf("asset %s free_decimal: %w", assetCode, err)
		}
		free = parsed
	}
	locked := 0.0
	if raw.Locked != nil {
		locked = *raw.Locked
	}
	lockedDecimal := stringValue(raw.LockedDecimal)
	if raw.Locked == nil && lockedDecimal != "" {
		parsed, err := parseSpotDecimal(lockedDecimal)
		if err != nil {
			return SpotAsset{}, fmt.Errorf("asset %s locked_decimal: %w", assetCode, err)
		}
		locked = parsed
	}

	return canonicalSpotAsset(SpotAsset{
		Asset:         assetCode,
		Free:          free,
		Locked:        locked,
		FreeDecimal:   freeDecimal,
		LockedDecimal: lockedDecimal,
		AvgEntryPrice: raw.AvgEntryPrice,
		Price:         raw.Price,
	})
}

func appendCanonicalSpotAsset(assets *[]SpotAsset, index map[string]int, asset SpotAsset) error {
	if existingIndex, ok := index[asset.Asset]; ok {
		existing := (*assets)[existingIndex]
		if existing.Free != asset.Free || existing.Locked != asset.Locked || existing.AvgEntryPrice != asset.AvgEntryPrice || !equalOptionalFloat(existing.Price, asset.Price) {
			return fmt.Errorf("conflicting duplicate asset %s", asset.Asset)
		}
		if err := rejectConflictingSpotDecimals(asset.Asset, "free", existing.FreeDecimal, asset.FreeDecimal); err != nil {
			return err
		}
		if err := rejectConflictingSpotDecimals(asset.Asset, "locked", existing.LockedDecimal, asset.LockedDecimal); err != nil {
			return err
		}
		if existing.FreeDecimal == "" {
			existing.FreeDecimal = asset.FreeDecimal
		}
		if existing.LockedDecimal == "" {
			existing.LockedDecimal = asset.LockedDecimal
		}
		(*assets)[existingIndex] = existing
		return nil
	}
	index[asset.Asset] = len(*assets)
	*assets = append(*assets, asset)
	return nil
}

func rejectConflictingSpotDecimals(asset, field, left, right string) error {
	left = strings.TrimSpace(left)
	right = strings.TrimSpace(right)
	if left == "" || right == "" {
		return nil
	}
	leftValue, ok := new(big.Rat).SetString(left)
	if !ok {
		return fmt.Errorf("asset %s has invalid %s_decimal", asset, field)
	}
	rightValue, ok := new(big.Rat).SetString(right)
	if !ok {
		return fmt.Errorf("asset %s has invalid %s_decimal", asset, field)
	}
	if leftValue.Cmp(rightValue) != 0 {
		return fmt.Errorf("conflicting duplicate asset %s %s_decimal", asset, field)
	}
	return nil
}

func validateDisplayAgainstDecimal(name string, display float64, decimal string) error {
	decimal = strings.TrimSpace(decimal)
	if decimal == "" {
		return nil
	}
	parsed, err := parseSpotDecimal(decimal)
	if err != nil {
		return fmt.Errorf("%s_decimal: %w", name, err)
	}
	if display != parsed {
		return fmt.Errorf("%s display conflicts with exact decimal", name)
	}
	return nil
}

func parseSpotDecimal(raw string) (float64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasPrefix(raw, "-") || strings.ContainsAny(raw, "eE") {
		return 0, fmt.Errorf("invalid unsigned plain decimal %q", raw)
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, fmt.Errorf("invalid unsigned plain decimal %q", raw)
	}
	return value, nil
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(*value)
}

func equalOptionalFloat(left, right *float64) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}
