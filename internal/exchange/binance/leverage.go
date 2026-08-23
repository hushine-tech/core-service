package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/marginmode"
)

type futuresLeverageManager struct {
	baseURL    string
	httpClient *http.Client
}

type symbolConfigLeverageResponse struct {
	Symbol     string `json:"symbol"`
	Leverage   int32  `json:"leverage"`
	MarginType string `json:"marginType"`
	Code       int    `json:"code"`
	Msg        string `json:"msg"`
}

type setLeverageResponse struct {
	Symbol   string `json:"symbol"`
	Leverage int32  `json:"leverage"`
	Code     int    `json:"code"`
	Msg      string `json:"msg"`
}

func (m futuresLeverageManager) GetFuturesLeverage(ctx context.Context, req adapter.FuturesLeverageRequest) (adapter.FuturesLeverageState, error) {
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" {
		return adapter.FuturesLeverageState{}, fmt.Errorf("futures leverage query requires symbol")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	body, statusCode, err := m.signedRequest(ctx, http.MethodGet, "/fapi/v1/symbolConfig", params, req.Credential)
	if err != nil {
		return adapter.FuturesLeverageState{}, err
	}
	if statusCode != http.StatusOK {
		return adapter.FuturesLeverageState{}, binanceStatusError(http.MethodGet, "/fapi/v1/symbolConfig", statusCode, body, req.Credential)
	}
	var raw []symbolConfigLeverageResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return adapter.FuturesLeverageState{}, fmt.Errorf("decode binance symbolConfig response: %w", err)
	}
	for _, item := range raw {
		if strings.EqualFold(item.Symbol, symbol) {
			if item.Code != 0 {
				return adapter.FuturesLeverageState{}, binanceStatusError(http.MethodGet, "/fapi/v1/symbolConfig", http.StatusOK, body, req.Credential)
			}
			marginType, err := marginmode.NormalizeFutures(item.MarginType)
			if err != nil {
				return adapter.FuturesLeverageState{}, err
			}
			return adapter.FuturesLeverageState{
				Symbol:     strings.ToUpper(item.Symbol),
				Leverage:   item.Leverage,
				MarginType: marginType,
			}, nil
		}
	}
	return adapter.FuturesLeverageState{}, fmt.Errorf("binance symbolConfig response did not include %s", symbol)
}

func (m futuresLeverageManager) SetFuturesLeverage(ctx context.Context, req adapter.FuturesLeverageRequest) (adapter.FuturesLeverageState, error) {
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" {
		return adapter.FuturesLeverageState{}, fmt.Errorf("futures leverage update requires symbol")
	}
	if req.Leverage <= 0 {
		return adapter.FuturesLeverageState{}, fmt.Errorf("futures leverage must be positive")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("leverage", fmt.Sprintf("%d", req.Leverage))
	body, statusCode, err := m.signedRequest(ctx, http.MethodPost, "/fapi/v1/leverage", params, req.Credential)
	if err != nil {
		return adapter.FuturesLeverageState{}, err
	}
	if statusCode != http.StatusOK {
		return adapter.FuturesLeverageState{}, binanceStatusError(http.MethodPost, "/fapi/v1/leverage", statusCode, body, req.Credential)
	}
	var raw setLeverageResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return adapter.FuturesLeverageState{}, fmt.Errorf("decode binance leverage response: %w", err)
	}
	if raw.Code != 0 {
		return adapter.FuturesLeverageState{}, binanceStatusError(http.MethodPost, "/fapi/v1/leverage", http.StatusOK, body, req.Credential)
	}
	if strings.TrimSpace(raw.Symbol) == "" {
		raw.Symbol = symbol
	}
	return adapter.FuturesLeverageState{
		Symbol:   strings.ToUpper(raw.Symbol),
		Leverage: raw.Leverage,
	}, nil
}

func (m futuresLeverageManager) signedRequest(ctx context.Context, method, path string, params url.Values, credential adapter.ParsedCredential) ([]byte, int, error) {
	apiKey := credential.Metadata["api_key"]
	apiSecret := credential.Metadata["api_secret"]
	if strings.TrimSpace(apiKey) == "" || strings.TrimSpace(apiSecret) == "" {
		return nil, 0, fmt.Errorf("%w: missing api_key or api_secret", ErrInvalidCredential)
	}
	if params == nil {
		params = url.Values{}
	}
	params.Set("timestamp", fmt.Sprintf("%d", time.Now().UnixMilli()))
	payload := params.Encode()
	rawQuery := payload
	if rawQuery != "" {
		rawQuery += "&"
	}
	rawQuery += "signature=" + url.QueryEscape(signQuery(payload, apiSecret))

	httpReq, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(m.baseURL, "/")+path+"?"+rawQuery, nil)
	if err != nil {
		return nil, 0, binanceTransportError(method, path, credential, err)
	}
	httpReq.Header.Set("X-MBX-APIKEY", apiKey)

	httpClient := m.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return nil, 0, binanceTransportError(method, path, credential, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, binanceTransportError(method, path, credential, err)
	}
	return body, resp.StatusCode, nil
}
