package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func readSpotAccountRiskFacts(ctx context.Context, baseURL string, client *http.Client, symbol string, credential adapter.ParsedCredential) (adapter.AccountFilterSnapshot, []adapter.SpotOpenOrderFact, error) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return adapter.AccountFilterSnapshot{}, nil, fmt.Errorf("Spot account filter symbol is required")
	}
	executor := orderExecutor{baseURL: strings.TrimRight(baseURL, "/"), httpClient: client}
	filterParams := url.Values{
		"symbol":    []string{symbol},
		"timestamp": []string{strconv.FormatInt(time.Now().UnixMilli(), 10)},
	}
	body, statusCode, err := executor.signedRequest(ctx, http.MethodGet, "/api/v3/myFilters", filterParams, credential)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, nil, err
	}
	if statusCode != http.StatusOK {
		return adapter.AccountFilterSnapshot{}, nil, binanceStatusError(http.MethodGet, "/api/v3/myFilters", statusCode, body, credential)
	}
	filters, err := parseSpotAccountFilterSnapshot(body)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, nil, err
	}

	orderParams := url.Values{"timestamp": []string{strconv.FormatInt(time.Now().UnixMilli(), 10)}}
	body, statusCode, err = executor.signedRequest(ctx, http.MethodGet, "/api/v3/openOrders", orderParams, credential)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, nil, err
	}
	if statusCode != http.StatusOK {
		return adapter.AccountFilterSnapshot{}, nil, binanceStatusError(http.MethodGet, "/api/v3/openOrders", statusCode, body, credential)
	}
	orders, err := parseSpotOpenOrderFacts(body)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, nil, err
	}
	return filters, orders, nil
}

func parseSpotAccountFilterSnapshot(body []byte) (adapter.AccountFilterSnapshot, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("decode Binance Spot myFilters: %w", err)
	}
	for _, name := range []string{"exchangeFilters", "symbolFilters", "assetFilters"} {
		if _, ok := fields[name]; !ok {
			return adapter.AccountFilterSnapshot{}, fmt.Errorf("Binance Spot myFilters missing %s", name)
		}
	}
	var exchangeRaw, symbolRaw []json.RawMessage
	var assetRaw []rawSpotAssetFilter
	if err := json.Unmarshal(fields["exchangeFilters"], &exchangeRaw); err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("decode Binance Spot exchange filters: %w", err)
	}
	if err := json.Unmarshal(fields["symbolFilters"], &symbolRaw); err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("decode Binance Spot symbol filters: %w", err)
	}
	if err := json.Unmarshal(fields["assetFilters"], &assetRaw); err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("decode Binance Spot asset filters: %w", err)
	}
	exchangeFilters, err := parseSpotFilterList(exchangeRaw)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("parse Binance Spot exchange filters: %w", err)
	}
	symbolFilters, err := parseSpotFilterList(symbolRaw)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("parse Binance Spot symbol filters: %w", err)
	}
	assetFilters, err := parseSpotAssetFilters(assetRaw)
	if err != nil {
		return adapter.AccountFilterSnapshot{}, fmt.Errorf("parse Binance Spot asset filters: %w", err)
	}
	return adapter.AccountFilterSnapshot{ExchangeFilters: exchangeFilters, SymbolFilters: symbolFilters, AssetFilters: assetFilters}, nil
}

func parseSpotOpenOrderFacts(body []byte) ([]adapter.SpotOpenOrderFact, error) {
	var raw []struct {
		Symbol      string `json:"symbol"`
		Side        string `json:"side"`
		OrigQty     string `json:"origQty"`
		ExecutedQty string `json:"executedQty"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode Binance Spot openOrders: %w", err)
	}
	out := make([]adapter.SpotOpenOrderFact, 0, len(raw))
	for _, item := range raw {
		item.Symbol = strings.ToUpper(strings.TrimSpace(item.Symbol))
		item.Side = strings.ToUpper(strings.TrimSpace(item.Side))
		orig, _, _, origErr := parseSpotAccountDecimal(item.OrigQty)
		executed, _, _, executedErr := parseSpotAccountDecimal(item.ExecutedQty)
		if item.Symbol == "" || (item.Side != "BUY" && item.Side != "SELL") || origErr != nil || executedErr != nil || executed.Cmp(orig) > 0 {
			return nil, fmt.Errorf("invalid Binance Spot open order fact")
		}
		out = append(out, adapter.SpotOpenOrderFact{
			Symbol:             item.Symbol,
			Side:               item.Side,
			OrigQtyDecimal:     item.OrigQty,
			ExecutedQtyDecimal: item.ExecutedQty,
		})
	}
	return out, nil
}
