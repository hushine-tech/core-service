package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type spotReferencePriceFact struct {
	ReferencePriceDecimal string
	AveragePriceDecimal   string
	AveragePriceMins      int32
}

func readSpotReferencePrice(ctx context.Context, baseURL string, client *http.Client, symbol string, requiredAvgPriceMins int32) (spotReferencePriceFact, error) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return spotReferencePriceFact{}, fmt.Errorf("Spot reference price symbol is required")
	}
	referenceBody, err := readSpotPublicJSON(ctx, baseURL, client, "/api/v3/referencePrice", url.Values{"symbol": []string{symbol}})
	if err != nil {
		return spotReferencePriceFact{}, err
	}
	var reference struct {
		ReferencePrice *string `json:"referencePrice"`
		Code           int     `json:"code"`
		Message        string  `json:"msg"`
	}
	if err := json.Unmarshal(referenceBody, &reference); err != nil {
		return spotReferencePriceFact{}, fmt.Errorf("decode Binance Spot reference price: %w", err)
	}
	if reference.ReferencePrice != nil {
		value := strings.TrimSpace(*reference.ReferencePrice)
		decimal, _, _, err := parseSpotAccountDecimal(value)
		if err != nil || decimal.Sign() <= 0 {
			return spotReferencePriceFact{}, fmt.Errorf("invalid Binance Spot reference price")
		}
		return spotReferencePriceFact{ReferencePriceDecimal: value}, nil
	}
	if reference.Code != 0 && reference.Code != -2043 {
		return spotReferencePriceFact{}, fmt.Errorf("Binance Spot reference price failed: code=%d message=%s", reference.Code, strings.TrimSpace(reference.Message))
	}

	averageBody, err := readSpotPublicJSON(ctx, baseURL, client, "/api/v3/avgPrice", url.Values{"symbol": []string{symbol}})
	if err != nil {
		return spotReferencePriceFact{}, err
	}
	var average struct {
		Mins  int32  `json:"mins"`
		Price string `json:"price"`
	}
	if err := json.Unmarshal(averageBody, &average); err != nil {
		return spotReferencePriceFact{}, fmt.Errorf("decode Binance Spot average price: %w", err)
	}
	if average.Mins != requiredAvgPriceMins {
		return spotReferencePriceFact{}, fmt.Errorf("Binance Spot average price mins=%d does not match required avgPriceMins=%d", average.Mins, requiredAvgPriceMins)
	}
	average.Price = strings.TrimSpace(average.Price)
	decimal, _, _, err := parseSpotAccountDecimal(average.Price)
	if err != nil || decimal.Sign() <= 0 {
		return spotReferencePriceFact{}, fmt.Errorf("invalid Binance Spot average price")
	}
	return spotReferencePriceFact{
		ReferencePriceDecimal: average.Price,
		AveragePriceDecimal:   average.Price,
		AveragePriceMins:      average.Mins,
	}, nil
}

func readSpotPublicJSON(ctx context.Context, baseURL string, client *http.Client, path string, params url.Values) ([]byte, error) {
	endpoint := strings.TrimRight(strings.TrimSpace(baseURL), "/") + path
	if len(params) > 0 {
		endpoint += "?" + params.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("create Binance Spot request %s: %w", path, err)
	}
	if client == nil {
		client = &http.Client{}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, binanceTransportError(http.MethodGet, path, adapter.ParsedCredential{}, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("read Binance Spot response %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, binanceStatusError(http.MethodGet, path, resp.StatusCode, body, adapter.ParsedCredential{})
	}
	return body, nil
}
