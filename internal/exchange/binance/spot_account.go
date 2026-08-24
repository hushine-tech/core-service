package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type spotAccountReader struct {
	route          adapter.Route
	baseURL        string
	httpClient     *http.Client
	metadataReader adapter.SpotSymbolRulesSnapshotReader
	now            func() time.Time
}

type spotAccountResponse struct {
	CanTrade    bool           `json:"canTrade"`
	AccountType string         `json:"accountType"`
	Permissions []string       `json:"permissions"`
	Balances    *[]spotBalance `json:"balances"`
}

type spotBalance struct {
	Asset  string `json:"asset"`
	Free   string `json:"free"`
	Locked string `json:"locked"`
}

type binanceErrorResponse struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
}

func (r spotAccountReader) ReadPortfolioSnapshot(ctx context.Context, req adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	body, statusCode, err := r.readAccount(ctx, req.Credential)
	if err != nil {
		return adapter.PortfolioSnapshot{}, err
	}
	if statusCode != http.StatusOK {
		return adapter.PortfolioSnapshot{}, classifySpotAccountStatus(statusCode, body, req.Credential)
	}

	var raw spotAccountResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "invalid account response")
	}
	if raw.Balances == nil || strings.TrimSpace(raw.AccountType) == "" {
		return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "missing required account fields")
	}
	if !raw.CanTrade {
		return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountTradingDisabled, 0, 0, "spot trading is disabled")
	}
	if !containsPermission(raw.Permissions, "SPOT") {
		return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountPermission, 0, 0, "SPOT permission is missing")
	}

	balances := make([]adapter.BalanceEntry, 0, len(*raw.Balances))
	assets := make([]domain.SpotAsset, 0, len(*raw.Balances))
	var usdtFree float64
	usdtWalletExact := new(big.Rat)
	for index, balance := range *raw.Balances {
		assetCode := balance.Asset
		if strings.TrimSpace(assetCode) == "" {
			return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, fmt.Sprintf("balance %d has no asset", index))
		}
		freeRat, freeDisplay, freeScale, err := parseSpotAccountDecimal(balance.Free)
		if err != nil {
			return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, fmt.Sprintf("asset %s has invalid free balance", assetCode))
		}
		lockedRat, lockedDisplay, lockedScale, err := parseSpotAccountDecimal(balance.Locked)
		if err != nil {
			return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, fmt.Sprintf("asset %s has invalid locked balance", assetCode))
		}
		// Keep USDT as the canonical quote-asset anchor even when the account is
		// empty. Dropping every zero balance makes a valid, fully-closed account
		// indistinguishable from a malformed response to reconciliation.
		if freeRat.Sign() == 0 && lockedRat.Sign() == 0 && assetCode != "USDT" {
			continue
		}
		walletRat := new(big.Rat).Add(freeRat, lockedRat)
		walletScale := freeScale
		if lockedScale > walletScale {
			walletScale = lockedScale
		}
		walletDecimal := walletRat.FloatString(walletScale)
		walletDisplay, _ := walletRat.Float64()
		balances = append(balances, adapter.BalanceEntry{
			Asset:            assetCode,
			WalletBalance:    walletDisplay,
			AvailableBalance: freeDisplay,
			Locked:           lockedDisplay,
			AvailableDecimal: strings.TrimSpace(balance.Free),
			LockedDecimal:    strings.TrimSpace(balance.Locked),
			WalletDecimal:    walletDecimal,
		})
		assets = append(assets, domain.SpotAsset{
			Asset:         assetCode,
			FreeDecimal:   balance.Free,
			LockedDecimal: balance.Locked,
		})
		if assetCode == "USDT" {
			usdtFree = freeDisplay
			usdtWalletExact.Set(walletRat)
			balances[len(balances)-1].ValueUSDT = walletDisplay
		}
	}
	spotSymbols, totalValue, err := r.valueRequestedSpotAssets(ctx, req, assets, balances, usdtWalletExact)
	if err != nil {
		return adapter.PortfolioSnapshot{}, err
	}
	wallet := domain.SpotWallet{Assets: assets}
	if err := wallet.Validate(); err != nil {
		return adapter.PortfolioSnapshot{}, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, fmt.Sprintf("non-canonical Spot wallet: %v", err))
	}

	readAt := time.Now().UTC()
	if r.now != nil {
		readAt = r.now().UTC()
	}
	info := domain.OnlinePortfolioInfo{
		PortfolioID:      req.PortfolioID,
		Environment:      r.route.Environment,
		Spot:             wallet,
		TotalValue:       totalValue,
		WalletBalance:    totalValue,
		AvailableBalance: usdtFree,
		UpdatedAt:        readAt,
	}
	return adapter.PortfolioSnapshot{
		UserID:           req.UserID,
		PortfolioID:      req.PortfolioID,
		VenueID:          req.VenueID,
		Exchange:         r.route.Exchange,
		Environment:      r.route.Environment,
		Market:           r.route.Market,
		TotalValue:       totalValue,
		WalletBalance:    totalValue,
		AvailableBalance: usdtFree,
		Balances:         balances,
		SpotSymbols:      spotSymbols,
		SpotAccount: &adapter.SpotAccountCapability{
			CanTrade:    raw.CanTrade,
			AccountType: strings.TrimSpace(raw.AccountType),
			Permissions: append([]string(nil), raw.Permissions...),
		},
		OnlineInfo: &info,
		UpdatedAt:  readAt,
		RawPayload: append(json.RawMessage(nil), body...),
	}, nil
}

func (r spotAccountReader) valueRequestedSpotAssets(
	ctx context.Context,
	req adapter.PortfolioSnapshotRequest,
	assets []domain.SpotAsset,
	balances []adapter.BalanceEntry,
	usdtValue *big.Rat,
) ([]adapter.SpotSymbolMetadata, float64, error) {
	if len(req.Symbols) == 0 {
		display, _ := usdtValue.Float64()
		return nil, display, nil
	}
	if r.metadataReader == nil {
		return nil, 0, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "Spot metadata reader is unavailable for valuation")
	}
	metadataSnapshot, err := r.metadataReader.ReadSpotSymbolRulesSnapshot(ctx, adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: req.VenueID, Exchange: r.route.Exchange, Environment: r.route.Environment, Market: r.route.Market,
		Credential: req.Credential, Symbols: append([]string(nil), req.Symbols...),
	})
	if err != nil {
		return nil, 0, err
	}
	assetIndexes := make(map[string]int, len(assets))
	balanceIndexes := make(map[string]int, len(balances))
	for index := range assets {
		assetIndexes[strings.ToUpper(strings.TrimSpace(assets[index].Asset))] = index
	}
	for index := range balances {
		balanceIndexes[strings.ToUpper(strings.TrimSpace(balances[index].Asset))] = index
	}
	metadata := make([]adapter.SpotSymbolMetadata, 0, len(req.Symbols))
	valuedAssets := make(map[string]struct{})
	type valuationTarget struct {
		symbol     string
		baseAsset  string
		assetIndex int
	}
	targets := make([]valuationTarget, 0, len(req.Symbols))
	total := new(big.Rat).Set(usdtValue)
	for _, symbol := range normalizeRequestedSpotSymbols(req.Symbols) {
		rule, ok := metadataSnapshot.RulesBySymbol[symbol]
		if !ok || !strings.EqualFold(strings.TrimSpace(rule.Symbol), symbol) {
			return nil, 0, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "Spot metadata omitted requested symbol")
		}
		metadata = append(metadata, spotMetadataFromRule(rule, metadataSnapshot.ReadAt))
		baseAsset := strings.ToUpper(strings.TrimSpace(rule.BaseAsset))
		if !strings.EqualFold(strings.TrimSpace(rule.QuoteAsset), "USDT") || baseAsset == "" {
			return nil, 0, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "Spot valuation requires a USDT symbol with base asset metadata")
		}
		assetIndex, held := assetIndexes[baseAsset]
		if !held || baseAsset == "USDT" {
			continue
		}
		if _, duplicate := valuedAssets[baseAsset]; duplicate {
			return nil, 0, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "multiple requested symbols map to one Spot base asset")
		}
		valuedAssets[baseAsset] = struct{}{}
		targets = append(targets, valuationTarget{symbol: symbol, baseAsset: baseAsset, assetIndex: assetIndex})
	}
	priceSymbols := make([]string, 0, len(targets))
	for _, target := range targets {
		priceSymbols = append(priceSymbols, target.symbol)
	}
	prices, err := readSpotTickerPrices(ctx, r.baseURL, r.httpClient, priceSymbols)
	if err != nil {
		return nil, 0, err
	}
	for _, target := range targets {
		price, ok := prices[target.symbol]
		if !ok {
			return nil, 0, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "Spot ticker price omitted requested symbol")
		}
		priceCopy := price.decimal
		assets[target.assetIndex].PriceDecimal = &priceCopy
		free, freeOK := new(big.Rat).SetString(assets[target.assetIndex].FreeDecimal)
		locked, lockedOK := new(big.Rat).SetString(assets[target.assetIndex].LockedDecimal)
		if !freeOK || !lockedOK {
			return nil, 0, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "invalid exact Spot balance during valuation")
		}
		quantity := new(big.Rat).Add(free, locked)
		valueRat := new(big.Rat).Mul(quantity, price.value)
		total.Add(total, valueRat)
		value, _ := valueRat.Float64()
		if balanceIndex, ok := balanceIndexes[target.baseAsset]; ok {
			balances[balanceIndex].ValueUSDT = value
		}
	}
	totalDisplay, _ := total.Float64()
	if math.IsInf(totalDisplay, 0) || math.IsNaN(totalDisplay) {
		return nil, 0, spotAccountError(adapter.CodeSpotAccountSchema, 0, 0, "Spot valuation cannot be displayed")
	}
	return metadata, totalDisplay, nil
}

func normalizeRequestedSpotSymbols(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.ToUpper(strings.TrimSpace(value))
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func spotMetadataFromRule(rule adapter.SpotSymbolRule, readAt time.Time) adapter.SpotSymbolMetadata {
	permissionSets := make([][]string, len(rule.PermissionSets))
	for index := range rule.PermissionSets {
		permissionSets[index] = append([]string(nil), rule.PermissionSets[index]...)
	}
	return adapter.SpotSymbolMetadata{
		Symbol: rule.Symbol, Status: rule.Status, BaseAsset: rule.BaseAsset, QuoteAsset: rule.QuoteAsset,
		BaseAssetPrecision: rule.BaseAssetPrecision, QuoteAssetPrecision: rule.QuoteAssetPrecision,
		SpotTradingAllowed: rule.SpotTradingAllowed, PermissionSets: permissionSets,
		OrderTypes: append([]string(nil), rule.OrderTypes...), Filters: append([]adapter.SymbolFilter(nil), rule.Filters...), SnapshotTime: readAt,
	}
}

type exactSpotTickerPrice struct {
	decimal string
	value   *big.Rat
}

func readSpotTickerPrices(ctx context.Context, baseURL string, client *http.Client, symbols []string) (map[string]exactSpotTickerPrice, error) {
	requested := normalizeRequestedSpotSymbols(symbols)
	if len(requested) == 0 {
		return map[string]exactSpotTickerPrice{}, nil
	}
	params := url.Values{}
	if len(requested) == 1 {
		params.Set("symbol", requested[0])
	} else {
		encoded, err := json.Marshal(requested)
		if err != nil {
			return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "encode Spot ticker symbols")
		}
		params.Set("symbols", string(encoded))
	}
	body, err := readSpotPublicJSON(ctx, baseURL, client, "/api/v3/ticker/price", params)
	if err != nil {
		return nil, err
	}
	type tickerPrice struct {
		Symbol string `json:"symbol"`
		Price  string `json:"price"`
	}
	rows := make([]tickerPrice, 0, len(requested))
	if len(requested) == 1 {
		var row tickerPrice
		if err := json.Unmarshal(body, &row); err != nil {
			return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "invalid Spot ticker price response")
		}
		rows = append(rows, row)
	} else if err := json.Unmarshal(body, &rows); err != nil {
		return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "invalid Spot ticker price response")
	}
	wanted := make(map[string]struct{}, len(requested))
	for _, symbol := range requested {
		wanted[symbol] = struct{}{}
	}
	prices := make(map[string]exactSpotTickerPrice, len(requested))
	for _, row := range rows {
		symbol := strings.ToUpper(strings.TrimSpace(row.Symbol))
		if _, ok := wanted[symbol]; !ok {
			return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "Spot ticker price returned an unrequested symbol")
		}
		if _, duplicate := prices[symbol]; duplicate {
			return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "Spot ticker price returned a duplicate symbol")
		}
		priceRat, _, _, err := parseSpotAccountDecimal(row.Price)
		if err != nil || priceRat.Sign() <= 0 {
			return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "invalid Spot ticker price")
		}
		prices[symbol] = exactSpotTickerPrice{decimal: row.Price, value: priceRat}
	}
	if len(prices) != len(wanted) {
		return nil, spotTickerError(adapter.CodeSpotAccountSchema, 0, 0, "Spot ticker price omitted requested symbol")
	}
	return prices, nil
}

func (r spotAccountReader) readAccount(ctx context.Context, credential adapter.ParsedCredential) ([]byte, int, error) {
	apiKey := strings.TrimSpace(credential.Metadata["api_key"])
	apiSecret := strings.TrimSpace(credential.Metadata["api_secret"])
	if apiKey == "" || apiSecret == "" {
		return nil, 0, spotAccountError(adapter.CodeSpotAccountSignature, 0, 0, "missing Binance credential")
	}
	now := time.Now().UTC()
	if r.now != nil {
		now = r.now().UTC()
	}
	params := url.Values{"timestamp": []string{strconv.FormatInt(now.UnixMilli(), 10)}}
	params.Set("signature", signQuery(params.Encode(), apiSecret))
	endpoint := strings.TrimRight(r.baseURL, "/") + "/api/v3/account?" + params.Encode()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, spotAccountError(adapter.CodeSpotAccountNetwork, 0, 0, "create account request")
	}
	httpReq.Header.Set("X-MBX-APIKEY", apiKey)
	client := r.httpClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		safeErr := binanceTransportError(http.MethodGet, "/api/v3/account", credential, err)
		safeErr.Code = adapter.CodeSpotAccountNetwork
		return nil, 0, safeErr
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, 0, spotAccountError(adapter.CodeSpotAccountNetwork, resp.StatusCode, 0, "read account response")
	}
	return body, resp.StatusCode, nil
}

func classifySpotAccountStatus(statusCode int, body []byte, credential adapter.ParsedCredential) error {
	var raw binanceErrorResponse
	_ = json.Unmarshal(body, &raw)
	code := adapter.CodeSpotAccountNetwork
	retryable := statusCode == http.StatusTooManyRequests || statusCode >= http.StatusInternalServerError
	switch {
	case raw.Code == -1022:
		code = adapter.CodeSpotAccountSignature
		retryable = false
	case raw.Code == -2014 || raw.Code == -2015 || statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		code = adapter.CodeSpotAccountPermission
		retryable = false
	}
	message := strings.TrimSpace(raw.Msg)
	if message == "" {
		message = http.StatusText(statusCode)
	}
	err := spotAccountError(code, statusCode, raw.Code, message, credential)
	err.Retryable = retryable
	return err
}

func spotAccountError(code string, statusCode, binanceCode int, message string, credentials ...adapter.ParsedCredential) adapter.Error {
	return spotEndpointError("/api/v3/account", code, statusCode, binanceCode, message, credentials...)
}

func spotTickerError(code string, statusCode, binanceCode int, message string, credentials ...adapter.ParsedCredential) adapter.Error {
	return spotEndpointError("/api/v3/ticker/price", code, statusCode, binanceCode, message, credentials...)
}

func spotEndpointError(endpoint, code string, statusCode, binanceCode int, message string, credentials ...adapter.ParsedCredential) adapter.Error {
	credential := adapter.ParsedCredential{}
	if len(credentials) > 0 {
		credential = credentials[0]
	}
	return adapter.Error{
		Code:        code,
		Method:      http.MethodGet,
		Endpoint:    endpoint,
		HTTPStatus:  statusCode,
		BinanceCode: binanceCode,
		Message:     sanitizeBinanceText(message, credential),
		Retryable:   code == adapter.CodeSpotAccountNetwork,
	}
}

func parseSpotAccountDecimal(raw string) (*big.Rat, float64, int, error) {
	value, err := domain.ParseSpotDecimal(raw)
	if err != nil {
		return nil, 0, 0, err
	}
	display, _ := value.Float64()
	if math.IsInf(display, 0) || math.IsNaN(display) {
		return nil, 0, 0, fmt.Errorf("decimal cannot be displayed")
	}
	scale := 0
	if decimal := strings.IndexByte(raw, '.'); decimal >= 0 {
		scale = len(raw) - decimal - 1
	}
	return value, display, scale, nil
}

func containsPermission(values []string, want string) bool {
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), want) {
			return true
		}
	}
	return false
}
