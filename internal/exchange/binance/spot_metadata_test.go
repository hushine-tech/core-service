package binance

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestSpotMetadataPreservesOfficialFiltersAndPermissionsExactly(t *testing.T) {
	readAt := time.Unix(100, 0).UTC()
	snapshot, err := parseSpotExchangeInfo(
		[]byte(officialSpotExchangeInfoJSON("BTCUSDT")),
		[]string{"BTCUSDT"},
		"https://demo-api.binance.com/api/v3/exchangeInfo",
		domain.EnvironmentDemo,
		readAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	rule := snapshot.RulesBySymbol["BTCUSDT"]
	if rule.Symbol != "BTCUSDT" || rule.BaseAsset != "BTC" || rule.QuoteAsset != "USDT" || !rule.SpotTradingAllowed || rule.Status != "TRADING" {
		t.Fatalf("metadata = %#v", rule)
	}
	if !reflect.DeepEqual(rule.PermissionSets, [][]string{{"SPOT", "MARGIN"}, {"TRD_GRP_004", "TRD_GRP_005"}}) {
		t.Fatalf("permission sets = %#v", rule.PermissionSets)
	}
	lot := requireSpotFilter(t, rule.Filters, "LOT_SIZE")
	if lot.MinQty != "0.00001000" || lot.MaxQty != "9000.00000000" || lot.StepSize != "0.00001000" {
		t.Fatalf("LOT_SIZE = %#v", lot)
	}
	price := requireSpotFilter(t, rule.Filters, "PRICE_FILTER")
	if price.MinPrice != "0.01000000" || price.MaxPrice != "1000000.00000000" || price.TickSize != "0.01000000" {
		t.Fatalf("PRICE_FILTER = %#v", price)
	}
	notional := requireSpotFilter(t, rule.Filters, "NOTIONAL")
	if notional.MinNotional != "5.00000000" || notional.MaxNotional != "9000000.00000000" || !notional.ApplyMinToMarket || notional.ApplyMaxToMarket {
		t.Fatalf("NOTIONAL = %#v", notional)
	}
	maxPosition := requireSpotFilter(t, rule.Filters, "MAX_POSITION")
	if maxPosition.MaxPosition != "100.00000000" {
		t.Fatalf("MAX_POSITION = %#v", maxPosition)
	}
	maxOrders := requireSpotFilter(t, rule.Filters, "MAX_NUM_ORDERS")
	if maxOrders.MaxNumOrders != 200 {
		t.Fatalf("MAX_NUM_ORDERS = %#v", maxOrders)
	}
	if requireSpotFilter(t, rule.Filters, "MAX_NUM_ALGO_ORDERS").MaxNumAlgoOrders != 25 ||
		requireSpotFilter(t, rule.Filters, "MAX_NUM_ICEBERG_ORDERS").MaxNumIcebergOrders != 10 ||
		requireSpotFilter(t, rule.Filters, "MAX_NUM_ORDER_AMENDS").MaxNumOrderAmends != 7 ||
		requireSpotFilter(t, rule.Filters, "MAX_NUM_ORDER_LISTS").MaxNumOrderLists != 3 {
		t.Fatalf("order count filters = %#v", rule.Filters)
	}
	disabledMarketLot := requireSpotFilter(t, rule.Filters, "MARKET_LOT_SIZE")
	if disabledMarketLot.MinQty != "0.00000000" || disabledMarketLot.StepSize != "0.00000000" || disabledMarketLot.ApplyToMarket {
		t.Fatalf("disabled MARKET_LOT_SIZE zero values = %#v", disabledMarketLot)
	}
	unknown := requireSpotFilter(t, rule.Filters, "FUTURE_FILTER")
	if unknown.RawJSON == "" || !json.Valid([]byte(unknown.RawJSON)) {
		t.Fatalf("unknown filter raw JSON = %q", unknown.RawJSON)
	}
	if !snapshot.ReadAt.Equal(readAt) || snapshot.Environment != domain.EnvironmentDemo {
		t.Fatalf("snapshot identity = %#v", snapshot)
	}
	if requireSpotFilter(t, snapshot.AccountFilters.ExchangeFilters, "EXCHANGE_MAX_NUM_ORDERS").MaxNumOrders != 1000 ||
		requireSpotFilter(t, snapshot.AccountFilters.SymbolFilters, "MAX_NUM_ORDERS").MaxNumOrders != 50 ||
		len(snapshot.AccountFilters.AssetFilters) != 1 || snapshot.AccountFilters.AssetFilters[0].Asset != "BTC" || snapshot.AccountFilters.AssetFilters[0].Limit != "100.00000000" {
		t.Fatalf("account filters = %#v", snapshot.AccountFilters)
	}
}

func TestSpotMetadataRejectsMalformedPermissionSetsDuplicateFiltersAndMissingSymbols(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		requested []string
	}{
		{name: "empty outer set", body: spotExchangeInfoWithPermissionSets("BTCUSDT", `[]`), requested: []string{"BTCUSDT"}},
		{name: "empty inner set", body: spotExchangeInfoWithPermissionSets("BTCUSDT", `[[]]`), requested: []string{"BTCUSDT"}},
		{name: "blank alternative", body: spotExchangeInfoWithPermissionSets("BTCUSDT", `[["SPOT",""]]`), requested: []string{"BTCUSDT"}},
		{name: "missing requested symbol", body: officialSpotExchangeInfoJSON("ETHUSDT"), requested: []string{"BTCUSDT"}},
		{name: "duplicate response symbol", body: `{"symbols":[` + officialSpotSymbolJSON("BTCUSDT") + `,` + officialSpotSymbolJSON("BTCUSDT") + `]}`, requested: []string{"BTCUSDT"}},
		{name: "duplicate filter", body: `{"symbols":[` + officialSpotSymbolWithFiltersJSON("BTCUSDT", `[{"filterType":"LOT_SIZE","minQty":"0.1","maxQty":"10","stepSize":"0.1"},{"filterType":"LOT_SIZE","minQty":"0.1","maxQty":"10","stepSize":"0.1"}]`) + `]}`, requested: []string{"BTCUSDT"}},
		{name: "malformed decimal", body: `{"symbols":[` + officialSpotSymbolWithFiltersJSON("BTCUSDT", `[{"filterType":"LOT_SIZE","minQty":"1e-8","maxQty":"10","stepSize":"0.1"}]`) + `]}`, requested: []string{"BTCUSDT"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseSpotExchangeInfo([]byte(tc.body), tc.requested, "endpoint", domain.EnvironmentDemo, time.Now()); err == nil {
				t.Fatal("expected metadata schema error")
			}
		})
	}
}

func TestSpotMetadataMissingSymbolReturnsTypedPartialSnapshot(t *testing.T) {
	snapshot, err := parseSpotExchangeInfo(
		[]byte(officialSpotExchangeInfoJSON("BTCUSDT")),
		[]string{"BTCUSDT", "ETHUSDT"},
		"endpoint",
		domain.EnvironmentDemo,
		time.Now(),
	)
	if err == nil {
		t.Fatal("missing symbol error = nil")
	}
	var typed adapter.SpotMetadataError
	if !errors.As(err, &typed) || typed.Code != adapter.CodeSpotSymbolMissing || !reflect.DeepEqual(typed.Symbols, []string{"ETHUSDT"}) {
		t.Fatalf("missing symbol error = %#v (%v)", typed, err)
	}
	if snapshot.RulesBySymbol["BTCUSDT"].BaseAsset != "BTC" || len(snapshot.RulesBySymbol) != 1 {
		t.Fatalf("partial snapshot = %#v", snapshot)
	}
}

func TestSpotExchangeInfoReaderBatchesUniqueSymbolsOnOfficialEndpoint(t *testing.T) {
	var calls int
	var gotSymbols []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.Path != "/api/v3/exchangeInfo" {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		encoded := r.URL.Query().Get("symbols")
		if err := json.Unmarshal([]byte(encoded), &gotSymbols); err != nil {
			t.Fatalf("symbols query %q: %v", encoded, err)
		}
		_, _ = w.Write([]byte(`{"exchangeFilters":[],"symbols":[` + officialSpotSymbolJSON("BTCUSDT") + `,` + officialSpotSymbolJSON("ETHUSDT") + `]}`))
	}))
	defer server.Close()

	reader := newSpotMetadataReader(server.URL, domain.EnvironmentDemo, server.Client(), time.Now)
	snapshot, err := reader.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
		Environment: domain.EnvironmentDemo,
		Symbols:     []string{"ethusdt", "BTCUSDT", "BTCUSDT"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || !reflect.DeepEqual(gotSymbols, []string{"BTCUSDT", "ETHUSDT"}) || len(snapshot.RulesBySymbol) != 2 {
		t.Fatalf("calls=%d query=%v snapshot=%#v", calls, gotSymbols, snapshot)
	}
	if _, err := url.Parse(snapshot.Endpoint); err != nil || snapshot.Endpoint == "" {
		t.Fatalf("endpoint = %q", snapshot.Endpoint)
	}
}

func TestFuturesSymbolRuleContractUnchanged(t *testing.T) {
	rule := adapter.SymbolRule{Symbol: "BTCUSDT", Market: domain.MarketPerpetualFutures, MinQty: 0.001, StepSize: 0.001, MinNotional: 5, TickSize: 0.1}
	if rule.Symbol != "BTCUSDT" || rule.Market != domain.MarketPerpetualFutures || rule.MinQty != 0.001 || rule.StepSize != 0.001 || rule.MinNotional != 5 || rule.TickSize != 0.1 {
		t.Fatalf("Futures SymbolRule changed: %#v", rule)
	}
}

func TestBacktestSpotMetadataUsesExplicitOfflineFixtureAndRejectsUnknownSymbols(t *testing.T) {
	reader := backtestSpotMetadataReader{route: adapter.Route{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
	}}
	snapshot, err := reader.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
		Symbols: []string{"BTCUSDT"},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := snapshot.RulesBySymbol["BTCUSDT"]
	if rule.BaseAsset != "BTC" || rule.QuoteAsset != "USDT" || requireSpotFilter(t, rule.Filters, "LOT_SIZE").StepSize != "0.00001000" {
		t.Fatalf("offline fixture = %#v", rule)
	}
	if _, err := reader.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
		Symbols: []string{"MADEUPUSDT"},
	}); err == nil {
		t.Fatal("unknown Backtest symbol must not be accepted by suffix inference")
	}
}

func requireSpotFilter(t *testing.T, filters []adapter.SymbolFilter, kind string) adapter.SymbolFilter {
	t.Helper()
	for _, filter := range filters {
		if filter.FilterType == kind {
			return filter
		}
	}
	t.Fatalf("filter %s missing from %#v", kind, filters)
	return adapter.SymbolFilter{}
}

func officialSpotExchangeInfoJSON(symbol string) string {
	return `{"exchangeFilters":[{"filterType":"EXCHANGE_MAX_NUM_ORDERS","maxNumOrders":1000}],"symbolFilters":[{"filterType":"MAX_NUM_ORDERS","maxNumOrders":50}],"assetFilters":[{"filterType":"MAX_ASSET","asset":"BTC","limit":"100.00000000"}],"symbols":[` + officialSpotSymbolJSON(symbol) + `]}`
}

func officialSpotSymbolJSON(symbol string) string {
	filters := `[
		{"filterType":"PRICE_FILTER","minPrice":"0.01000000","maxPrice":"1000000.00000000","tickSize":"0.01000000"},
		{"filterType":"LOT_SIZE","minQty":"0.00001000","maxQty":"9000.00000000","stepSize":"0.00001000"},
		{"filterType":"MARKET_LOT_SIZE","minQty":"0.00000000","maxQty":"1000.00000000","stepSize":"0.00000000"},
		{"filterType":"NOTIONAL","minNotional":"5.00000000","applyMinToMarket":true,"maxNotional":"9000000.00000000","applyMaxToMarket":false,"avgPriceMins":5},
		{"filterType":"MAX_POSITION","maxPosition":"100.00000000"},
		{"filterType":"MAX_NUM_ORDERS","maxNumOrders":200},
		{"filterType":"MAX_NUM_ALGO_ORDERS","maxNumAlgoOrders":25},
		{"filterType":"MAX_NUM_ICEBERG_ORDERS","maxNumIcebergOrders":10},
		{"filterType":"MAX_NUM_ORDER_AMENDS","maxNumOrderAmends":7},
		{"filterType":"MAX_NUM_ORDER_LISTS","maxNumOrderLists":3},
		{"filterType":"FUTURE_FILTER","newDecimal":"1.23000000"}
	]`
	return officialSpotSymbolWithFiltersJSON(symbol, filters)
}

func officialSpotSymbolWithFiltersJSON(symbol, filters string) string {
	base := "BTC"
	if symbol == "ETHUSDT" {
		base = "ETH"
	}
	return `{"symbol":"` + symbol + `","status":"TRADING","baseAsset":"` + base + `","baseAssetPrecision":8,"quoteAsset":"USDT","quoteAssetPrecision":8,"orderTypes":["LIMIT","MARKET"],"isSpotTradingAllowed":true,"permissions":[],"permissionSets":[["SPOT","MARGIN"],["TRD_GRP_004","TRD_GRP_005"]],"filters":` + filters + `}`
}

func spotExchangeInfoWithPermissionSets(symbol, sets string) string {
	return `{"symbols":[{"symbol":"` + symbol + `","status":"TRADING","baseAsset":"BTC","baseAssetPrecision":8,"quoteAsset":"USDT","quoteAssetPrecision":8,"orderTypes":["LIMIT","MARKET"],"isSpotTradingAllowed":true,"permissions":[],"permissionSets":` + sets + `,"filters":[]}]}`
}
