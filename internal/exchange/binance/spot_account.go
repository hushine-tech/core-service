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
	route      adapter.Route
	baseURL    string
	httpClient *http.Client
	now        func() time.Time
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
	var usdtFree, usdtWallet float64
	for index, balance := range *raw.Balances {
		assetCode := strings.ToUpper(strings.TrimSpace(balance.Asset))
		if assetCode == "" {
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
			Free:          freeDisplay,
			Locked:        lockedDisplay,
			FreeDecimal:   strings.TrimSpace(balance.Free),
			LockedDecimal: strings.TrimSpace(balance.Locked),
			Symbol:        assetCode,
			Qty:           freeDisplay,
		})
		if assetCode == "USDT" {
			usdtFree = freeDisplay
			usdtWallet = walletDisplay
		}
	}

	readAt := time.Now().UTC()
	if r.now != nil {
		readAt = r.now().UTC()
	}
	info := domain.OnlinePortfolioInfo{
		PortfolioID:      req.PortfolioID,
		Environment:      r.route.Environment,
		Spot:             domain.SpotWallet{Assets: assets},
		TotalValue:       usdtWallet,
		WalletBalance:    usdtWallet,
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
		TotalValue:       usdtWallet,
		WalletBalance:    usdtWallet,
		AvailableBalance: usdtFree,
		Balances:         balances,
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
	credential := adapter.ParsedCredential{}
	if len(credentials) > 0 {
		credential = credentials[0]
	}
	return adapter.Error{
		Code:        code,
		Method:      http.MethodGet,
		Endpoint:    "/api/v3/account",
		HTTPStatus:  statusCode,
		BinanceCode: binanceCode,
		Message:     sanitizeBinanceText(message, credential),
		Retryable:   code == adapter.CodeSpotAccountNetwork,
	}
}

func parseSpotAccountDecimal(raw string) (*big.Rat, float64, int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasPrefix(raw, "-") || strings.HasPrefix(raw, "+") || strings.ContainsAny(raw, "eE/") {
		return nil, 0, 0, fmt.Errorf("invalid unsigned plain decimal")
	}
	parts := strings.Split(raw, ".")
	if len(parts) > 2 || parts[0] == "" || (len(parts) == 2 && parts[1] == "") {
		return nil, 0, 0, fmt.Errorf("invalid unsigned plain decimal")
	}
	for _, part := range parts {
		for _, char := range part {
			if char < '0' || char > '9' {
				return nil, 0, 0, fmt.Errorf("invalid unsigned plain decimal")
			}
		}
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok || value.Sign() < 0 {
		return nil, 0, 0, fmt.Errorf("invalid unsigned plain decimal")
	}
	display, _ := value.Float64()
	if math.IsInf(display, 0) || math.IsNaN(display) {
		return nil, 0, 0, fmt.Errorf("decimal cannot be displayed")
	}
	scale := 0
	if len(parts) == 2 {
		scale = len(parts[1])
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
