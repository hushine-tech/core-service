package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/marginmode"
)

type futuresModeReader struct {
	baseURL    string
	httpClient *http.Client
}

type positionSideModeResponse struct {
	DualSidePosition *bool  `json:"dualSidePosition"`
	Code             int    `json:"code"`
	Msg              string `json:"msg"`
}

func (r futuresModeReader) GetFuturesPositionMode(ctx context.Context, req adapter.FuturesModeRequest) (string, error) {
	body, statusCode, err := r.signedRequest(ctx, http.MethodGet, "/fapi/v1/positionSide/dual", nil, req.Credential)
	if err != nil {
		return "", err
	}
	if statusCode != http.StatusOK {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/positionSide/dual", statusCode, body, req.Credential)
	}
	var raw positionSideModeResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return "", fmt.Errorf("decode binance position-side mode response: %w", err)
	}
	if raw.Code != 0 {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/positionSide/dual", http.StatusOK, body, req.Credential)
	}
	if raw.DualSidePosition == nil {
		return "", fmt.Errorf("binance position-side mode response did not include dualSidePosition")
	}
	if *raw.DualSidePosition {
		return "hedge", nil
	}
	return "one_way", nil
}

func (r futuresModeReader) GetFuturesSymbolMarginMode(ctx context.Context, req adapter.FuturesModeRequest) (string, error) {
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" {
		return "", fmt.Errorf("futures margin-mode query requires symbol")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	body, statusCode, err := r.signedRequest(ctx, http.MethodGet, "/fapi/v1/symbolConfig", params, req.Credential)
	if err != nil {
		return "", err
	}
	if statusCode != http.StatusOK {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/symbolConfig", statusCode, body, req.Credential)
	}
	var raw []symbolConfigLeverageResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return "", fmt.Errorf("decode binance symbolConfig response: %w", err)
	}
	if len(raw) != 1 {
		return "", fmt.Errorf("binance symbolConfig response must contain exactly one %s configuration", symbol)
	}
	if raw[0].Code != 0 {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/symbolConfig", http.StatusOK, body, req.Credential)
	}
	if strings.ToUpper(strings.TrimSpace(raw[0].Symbol)) != symbol {
		return "", fmt.Errorf("binance symbolConfig response did not include %s", symbol)
	}
	mode, err := marginmode.NormalizeFutures(raw[0].MarginType)
	if err != nil {
		return "", err
	}
	return mode, nil
}

func (r futuresModeReader) signedRequest(ctx context.Context, method, path string, params url.Values, credential adapter.ParsedCredential) ([]byte, int, error) {
	return futuresLeverageManager{baseURL: r.baseURL, httpClient: r.httpClient}.signedRequest(ctx, method, path, params, credential)
}
