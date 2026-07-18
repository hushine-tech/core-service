package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const spotMetadataTTL = 5 * time.Minute

type spotMetadataReader struct {
	endpoint    string
	environment domain.Environment
	cache       *spotMetadataCache
}

type backtestSpotMetadataReader struct {
	route adapter.Route
}

func (r backtestSpotMetadataReader) ReadSpotSymbolRulesSnapshot(_ context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	symbols, err := normalizeSpotMetadataSymbols(req.Symbols)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, err
	}
	fixtures := defaultBacktestSpotMetadataFixtures()
	rules := make(map[string]adapter.SpotSymbolRule, len(symbols))
	for _, symbol := range symbols {
		rule, ok := fixtures[symbol]
		if !ok {
			return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("backtest Spot metadata fixture missing symbol %s", symbol)
		}
		rules[symbol] = cloneSpotSymbolRule(rule)
	}
	return adapter.SpotSymbolRulesSnapshot{
		RulesBySymbol: rules,
		ReadAt:        time.Now().UTC(),
		Endpoint:      "backtest://binance/spot/exchangeInfo/offline-fixture-v1",
		Environment:   r.route.Environment,
	}, nil
}

func defaultBacktestSpotMetadataFixtures() map[string]adapter.SpotSymbolRule {
	identities := []struct {
		symbol string
		base   string
	}{
		{symbol: "1000SATSUSDT", base: "1000SATS"},
		{symbol: "BNBUSDT", base: "BNB"},
		{symbol: "BTCUSDT", base: "BTC"},
		{symbol: "ETHUSDT", base: "ETH"},
		{symbol: "SOLUSDT", base: "SOL"},
		{symbol: "ZECUSDT", base: "ZEC"},
	}
	fixtures := make(map[string]adapter.SpotSymbolRule, len(identities))
	for _, identity := range identities {
		fixtures[identity.symbol] = newBacktestSpotMetadataFixture(identity.symbol, identity.base)
	}
	return fixtures
}

func newBacktestSpotMetadataFixture(symbol, baseAsset string) adapter.SpotSymbolRule {
	return adapter.SpotSymbolRule{
		Symbol:              symbol,
		Status:              "TRADING",
		BaseAsset:           baseAsset,
		QuoteAsset:          "USDT",
		BaseAssetPrecision:  8,
		QuoteAssetPrecision: 8,
		SpotTradingAllowed:  true,
		PermissionSets:      [][]string{{"SPOT"}},
		OrderTypes:          []string{"MARKET", "LIMIT"},
		Filters: []adapter.SymbolFilter{
			{FilterType: "PRICE_FILTER", MinPrice: "0.01000000", MaxPrice: "1000000.00000000", TickSize: "0.01000000"},
			{FilterType: "LOT_SIZE", MinQty: "0.00001000", MaxQty: "9000.00000000", StepSize: "0.00001000"},
			{FilterType: "MARKET_LOT_SIZE", MinQty: "0.00000000", MaxQty: "1000.00000000", StepSize: "0.00000000"},
			{FilterType: "NOTIONAL", MinNotional: "5.00000000", MaxNotional: "9000000.00000000", ApplyMinToMarket: true, AvgPriceMins: 5},
			{FilterType: "MAX_POSITION", MaxPosition: "100.00000000"},
			{FilterType: "MAX_NUM_ORDERS", MaxNumOrders: 200},
		},
	}
}

func newSpotMetadataReader(baseURL string, environment domain.Environment, client *http.Client, now func() time.Time) *spotMetadataReader {
	endpoint := strings.TrimRight(strings.TrimSpace(baseURL), "/") + "/api/v3/exchangeInfo"
	source := spotMetadataHTTPSource{client: client, now: now}
	return &spotMetadataReader{
		endpoint:    endpoint,
		environment: environment,
		cache:       newSpotMetadataCache(source, now, spotMetadataTTL),
	}
}

func (r *spotMetadataReader) ReadSpotSymbolRulesSnapshot(ctx context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	if r == nil || r.cache == nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("Spot metadata reader is not configured")
	}
	req.Endpoint = r.endpoint
	req.Environment = r.environment
	if req.Exchange == 0 {
		req.Exchange = domain.ExchangeBinance
	}
	if req.Market == 0 {
		req.Market = domain.MarketSpot
	}
	return r.cache.ReadSpotSymbolRulesSnapshot(ctx, req)
}

type spotMetadataHTTPSource struct {
	client *http.Client
	now    func() time.Time
}

func (s spotMetadataHTTPSource) ReadSpotSymbolRulesSnapshot(ctx context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	symbols, err := normalizeSpotMetadataSymbols(req.Symbols)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, err
	}
	encoded, err := json.Marshal(symbols)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("encode Spot exchangeInfo symbols: %w", err)
	}
	endpoint := strings.TrimSpace(req.Endpoint)
	if endpoint == "" {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("Spot exchangeInfo endpoint is required")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("invalid Spot exchangeInfo endpoint: %w", err)
	}
	query := parsed.Query()
	query.Set("symbols", string(encoded))
	parsed.RawQuery = query.Encode()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("create Spot exchangeInfo request: %w", err)
	}
	client := s.client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("read Spot exchangeInfo: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("read Spot exchangeInfo response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return adapter.SpotSymbolRulesSnapshot{}, binanceStatusError(http.MethodGet, parsed.Path, resp.StatusCode, body, req.Credential)
	}
	readAt := time.Now().UTC()
	if s.now != nil {
		readAt = s.now().UTC()
	}
	return parseSpotExchangeInfo(body, symbols, endpoint, req.Environment, readAt)
}

type rawSpotExchangeInfo struct {
	ExchangeFilters []json.RawMessage       `json:"exchangeFilters"`
	SymbolFilters   []json.RawMessage       `json:"symbolFilters"`
	AssetFilters    []rawSpotAssetFilter    `json:"assetFilters"`
	Symbols         []rawSpotExchangeSymbol `json:"symbols"`
}

type rawSpotAssetFilter struct {
	FilterType string          `json:"filterType"`
	Asset      string          `json:"asset"`
	Limit      json.RawMessage `json:"limit"`
}

type rawSpotExchangeSymbol struct {
	Symbol              string            `json:"symbol"`
	Status              string            `json:"status"`
	BaseAsset           string            `json:"baseAsset"`
	QuoteAsset          string            `json:"quoteAsset"`
	BaseAssetPrecision  int32             `json:"baseAssetPrecision"`
	QuoteAssetPrecision int32             `json:"quoteAssetPrecision"`
	SpotTradingAllowed  bool              `json:"isSpotTradingAllowed"`
	OrderTypes          []string          `json:"orderTypes"`
	Permissions         []string          `json:"permissions"`
	PermissionSets      json.RawMessage   `json:"permissionSets"`
	Filters             []json.RawMessage `json:"filters"`
}

type rawSpotSymbolFilter struct {
	FilterType          string `json:"filterType"`
	MinPrice            string `json:"minPrice"`
	MaxPrice            string `json:"maxPrice"`
	TickSize            string `json:"tickSize"`
	MinQty              string `json:"minQty"`
	MaxQty              string `json:"maxQty"`
	StepSize            string `json:"stepSize"`
	MinNotional         string `json:"minNotional"`
	Notional            string `json:"notional"`
	MaxNotional         string `json:"maxNotional"`
	MultiplierUp        string `json:"multiplierUp"`
	MultiplierDown      string `json:"multiplierDown"`
	BidMultiplierUp     string `json:"bidMultiplierUp"`
	BidMultiplierDown   string `json:"bidMultiplierDown"`
	AskMultiplierUp     string `json:"askMultiplierUp"`
	AskMultiplierDown   string `json:"askMultiplierDown"`
	ApplyToMarket       bool   `json:"applyToMarket"`
	ApplyMinToMarket    bool   `json:"applyMinToMarket"`
	ApplyMaxToMarket    bool   `json:"applyMaxToMarket"`
	AvgPriceMins        int32  `json:"avgPriceMins"`
	Limit               int64  `json:"limit"`
	MaxPosition         string `json:"maxPosition"`
	MaxNumOrders        int64  `json:"maxNumOrders"`
	MaxNumAlgoOrders    int64  `json:"maxNumAlgoOrders"`
	MaxNumIcebergOrders int64  `json:"maxNumIcebergOrders"`
	MaxNumOrderAmends   int64  `json:"maxNumOrderAmends"`
	MaxNumOrderLists    int64  `json:"maxNumOrderLists"`
}

func parseSpotExchangeInfo(body []byte, requested []string, endpoint string, environment domain.Environment, readAt time.Time) (adapter.SpotSymbolRulesSnapshot, error) {
	symbols, err := normalizeSpotMetadataSymbols(requested)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, err
	}
	var raw rawSpotExchangeInfo
	if err := json.Unmarshal(body, &raw); err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("decode Binance Spot exchangeInfo: %w", err)
	}
	wanted := make(map[string]struct{}, len(symbols))
	for _, symbol := range symbols {
		wanted[symbol] = struct{}{}
	}
	rules := make(map[string]adapter.SpotSymbolRule, len(symbols))
	for _, item := range raw.Symbols {
		symbol := strings.ToUpper(strings.TrimSpace(item.Symbol))
		if _, ok := wanted[symbol]; !ok {
			continue
		}
		if _, duplicate := rules[symbol]; duplicate {
			return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("duplicate Binance Spot symbol %s", symbol)
		}
		rule, err := parseSpotSymbolRule(item)
		if err != nil {
			return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("parse Binance Spot symbol %s: %w", symbol, err)
		}
		rules[symbol] = rule
	}
	missing := make([]string, 0)
	for _, symbol := range symbols {
		if _, ok := rules[symbol]; !ok {
			missing = append(missing, symbol)
		}
	}
	exchangeFilters, err := parseSpotFilterList(raw.ExchangeFilters)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("parse exchange filters: %w", err)
	}
	symbolFilters, err := parseSpotFilterList(raw.SymbolFilters)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("parse account symbol filters: %w", err)
	}
	assetFilters, err := parseSpotAssetFilters(raw.AssetFilters)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("parse asset filters: %w", err)
	}
	snapshot := adapter.SpotSymbolRulesSnapshot{
		RulesBySymbol: rules,
		AccountFilters: adapter.AccountFilterSnapshot{
			ExchangeFilters: exchangeFilters,
			SymbolFilters:   symbolFilters,
			AssetFilters:    assetFilters,
		},
		ReadAt:      readAt.UTC(),
		Endpoint:    strings.TrimSpace(endpoint),
		Environment: environment,
	}
	if len(missing) > 0 {
		return snapshot, adapter.SpotMetadataError{
			Code: adapter.CodeSpotSymbolMissing, Symbols: missing,
			Message: fmt.Sprintf("Binance Spot exchangeInfo missing requested symbols %s", strings.Join(missing, ",")),
		}
	}
	return snapshot, nil
}

func parseSpotSymbolRule(raw rawSpotExchangeSymbol) (adapter.SpotSymbolRule, error) {
	symbol := strings.ToUpper(strings.TrimSpace(raw.Symbol))
	base := strings.ToUpper(strings.TrimSpace(raw.BaseAsset))
	quote := strings.ToUpper(strings.TrimSpace(raw.QuoteAsset))
	status := strings.ToUpper(strings.TrimSpace(raw.Status))
	if symbol == "" || base == "" || quote == "" || status == "" {
		return adapter.SpotSymbolRule{}, fmt.Errorf("required symbol identity is missing")
	}
	permissionSets, err := parseSpotPermissionSets(raw.PermissionSets)
	if err != nil {
		return adapter.SpotSymbolRule{}, err
	}
	filters, err := parseSpotFilterList(raw.Filters)
	if err != nil {
		return adapter.SpotSymbolRule{}, err
	}
	orderTypes := make([]string, 0, len(raw.OrderTypes))
	seenOrders := make(map[string]struct{}, len(raw.OrderTypes))
	for _, value := range raw.OrderTypes {
		value = strings.ToUpper(strings.TrimSpace(value))
		if value == "" {
			return adapter.SpotSymbolRule{}, fmt.Errorf("blank order type")
		}
		if _, duplicate := seenOrders[value]; duplicate {
			continue
		}
		seenOrders[value] = struct{}{}
		orderTypes = append(orderTypes, value)
	}
	return adapter.SpotSymbolRule{
		Symbol:              symbol,
		Status:              status,
		BaseAsset:           base,
		QuoteAsset:          quote,
		BaseAssetPrecision:  raw.BaseAssetPrecision,
		QuoteAssetPrecision: raw.QuoteAssetPrecision,
		SpotTradingAllowed:  raw.SpotTradingAllowed,
		PermissionSets:      permissionSets,
		OrderTypes:          orderTypes,
		Filters:             filters,
	}, nil
}

func parseSpotPermissionSets(raw json.RawMessage) ([][]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, fmt.Errorf("permissionSets is missing")
	}
	var sets [][]string
	if err := json.Unmarshal(raw, &sets); err != nil {
		return nil, fmt.Errorf("decode permissionSets: %w", err)
	}
	if len(sets) == 0 {
		return nil, fmt.Errorf("permissionSets is empty")
	}
	out := make([][]string, len(sets))
	for i, alternatives := range sets {
		if len(alternatives) == 0 {
			return nil, fmt.Errorf("permissionSets[%d] is empty", i)
		}
		out[i] = make([]string, len(alternatives))
		for j, alternative := range alternatives {
			alternative = strings.TrimSpace(alternative)
			if alternative == "" {
				return nil, fmt.Errorf("permissionSets[%d][%d] is blank", i, j)
			}
			out[i][j] = alternative
		}
	}
	return out, nil
}

func parseSpotFilterList(rawFilters []json.RawMessage) ([]adapter.SymbolFilter, error) {
	out := make([]adapter.SymbolFilter, 0, len(rawFilters))
	seen := make(map[string]struct{}, len(rawFilters))
	for _, raw := range rawFilters {
		filter, err := parseSpotSymbolFilter(raw)
		if err != nil {
			return nil, err
		}
		if _, duplicate := seen[filter.FilterType]; duplicate {
			return nil, fmt.Errorf("duplicate filter %s", filter.FilterType)
		}
		seen[filter.FilterType] = struct{}{}
		out = append(out, filter)
	}
	return out, nil
}

func parseSpotSymbolFilter(raw json.RawMessage) (adapter.SymbolFilter, error) {
	var decoded rawSpotSymbolFilter
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return adapter.SymbolFilter{}, fmt.Errorf("decode symbol filter: %w", err)
	}
	decoded.FilterType = strings.ToUpper(strings.TrimSpace(decoded.FilterType))
	if decoded.FilterType == "" {
		return adapter.SymbolFilter{}, fmt.Errorf("filterType is missing")
	}
	minNotional := firstNonEmpty(decoded.MinNotional, decoded.Notional)
	decimals := map[string]string{
		"minPrice": decoded.MinPrice, "maxPrice": decoded.MaxPrice, "tickSize": decoded.TickSize,
		"minQty": decoded.MinQty, "maxQty": decoded.MaxQty, "stepSize": decoded.StepSize,
		"minNotional": minNotional, "maxNotional": decoded.MaxNotional,
		"multiplierUp": decoded.MultiplierUp, "multiplierDown": decoded.MultiplierDown,
		"bidMultiplierUp": decoded.BidMultiplierUp, "bidMultiplierDown": decoded.BidMultiplierDown,
		"askMultiplierUp": decoded.AskMultiplierUp, "askMultiplierDown": decoded.AskMultiplierDown,
		"maxPosition": decoded.MaxPosition,
	}
	for name, value := range decimals {
		if strings.TrimSpace(value) == "" {
			continue
		}
		if _, _, _, err := parseSpotAccountDecimal(value); err != nil {
			return adapter.SymbolFilter{}, fmt.Errorf("%s has invalid decimal", name)
		}
	}
	return adapter.SymbolFilter{
		FilterType:          decoded.FilterType,
		MinPrice:            decoded.MinPrice,
		MaxPrice:            decoded.MaxPrice,
		TickSize:            decoded.TickSize,
		MinQty:              decoded.MinQty,
		MaxQty:              decoded.MaxQty,
		StepSize:            decoded.StepSize,
		MinNotional:         minNotional,
		MaxNotional:         decoded.MaxNotional,
		MultiplierUp:        decoded.MultiplierUp,
		MultiplierDown:      decoded.MultiplierDown,
		BidMultiplierUp:     decoded.BidMultiplierUp,
		BidMultiplierDown:   decoded.BidMultiplierDown,
		AskMultiplierUp:     decoded.AskMultiplierUp,
		AskMultiplierDown:   decoded.AskMultiplierDown,
		ApplyToMarket:       decoded.ApplyToMarket,
		ApplyMinToMarket:    decoded.ApplyMinToMarket,
		ApplyMaxToMarket:    decoded.ApplyMaxToMarket,
		AvgPriceMins:        decoded.AvgPriceMins,
		Limit:               decoded.Limit,
		MaxPosition:         decoded.MaxPosition,
		MaxNumOrders:        decoded.MaxNumOrders,
		MaxNumAlgoOrders:    decoded.MaxNumAlgoOrders,
		MaxNumIcebergOrders: decoded.MaxNumIcebergOrders,
		MaxNumOrderAmends:   decoded.MaxNumOrderAmends,
		MaxNumOrderLists:    decoded.MaxNumOrderLists,
		RawJSON:             string(append([]byte(nil), raw...)),
	}, nil
}

func parseSpotAssetFilters(raw []rawSpotAssetFilter) ([]adapter.AssetFilter, error) {
	out := make([]adapter.AssetFilter, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, item := range raw {
		kind := strings.ToUpper(strings.TrimSpace(item.FilterType))
		asset := strings.ToUpper(strings.TrimSpace(item.Asset))
		if kind == "" || asset == "" {
			return nil, fmt.Errorf("asset filter identity is missing")
		}
		key := kind + ":" + asset
		if _, duplicate := seen[key]; duplicate {
			return nil, fmt.Errorf("duplicate asset filter %s", key)
		}
		seen[key] = struct{}{}
		limit := strings.Trim(strings.TrimSpace(string(item.Limit)), `"`)
		if limit != "" {
			if _, _, _, err := parseSpotAccountDecimal(limit); err != nil {
				return nil, fmt.Errorf("asset filter %s has invalid limit", key)
			}
		}
		out = append(out, adapter.AssetFilter{FilterType: kind, Asset: asset, Limit: limit})
	}
	return out, nil
}

func normalizeSpotMetadataSymbols(values []string) ([]string, error) {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.ToUpper(strings.TrimSpace(value))
		if value == "" {
			return nil, fmt.Errorf("Spot metadata symbol is empty")
		}
		if _, duplicate := seen[value]; duplicate {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("at least one Spot metadata symbol is required")
	}
	sort.Strings(out)
	return out, nil
}
