package binance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type fundingFactReader struct {
	route      adapter.Route
	baseURL    string
	httpClient *http.Client
}

type fundingFactRow struct {
	Symbol      string `json:"symbol"`
	FundingTime int64  `json:"fundingTime"`
	FundingRate string `json:"fundingRate"`
	MarkPrice   string `json:"markPrice"`
}

type fundingFactResponseReader struct {
	reader  io.Reader
	readErr error
}

func (r *fundingFactResponseReader) Read(buffer []byte) (int, error) {
	read, err := r.reader.Read(buffer)
	if err != nil && !errors.Is(err, io.EOF) {
		r.readErr = err
	}
	return read, err
}

func (r fundingFactReader) ReadFundingFact(ctx context.Context, request adapter.FundingFactRequest) (adapter.FundingFact, error) {
	// Fact readers are shared by implementation; the registry binds the Venue.
	if request.Route.Implementation() != r.route.Implementation() || r.route.Exchange != domain.ExchangeBinance ||
		r.route.Market != domain.MarketPerpetualFutures ||
		(r.route.Environment != domain.EnvironmentDemo && r.route.Environment != domain.EnvironmentLive) {
		return adapter.FundingFact{}, adapter.RouteUnsupported(request.Route)
	}
	symbol := strings.ToUpper(strings.TrimSpace(request.Symbol))
	if symbol == "" || !strings.HasSuffix(symbol, "USDT") || request.FundingTime.IsZero() {
		return adapter.FundingFact{}, fmt.Errorf("binance Funding fact requires a USDT symbol and settlement time")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("startTime", strconv.FormatInt(request.FundingTime.UTC().UnixMilli(), 10))
	params.Set("limit", "2")
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(r.baseURL, "/")+"/fapi/v1/fundingRate?"+params.Encode(), nil)
	if err != nil {
		return adapter.FundingFact{}, err
	}
	response, err := r.httpClient.Do(httpRequest)
	if err != nil {
		if ctx.Err() != nil {
			return adapter.FundingFact{}, ctx.Err()
		}
		return adapter.FundingFact{}, binanceTransportError(http.MethodGet, "/fapi/v1/fundingRate", adapter.ParsedCredential{}, err)
	}
	defer response.Body.Close()
	var rows []fundingFactRow
	if response.StatusCode != http.StatusOK {
		return adapter.FundingFact{}, adapter.Error{
			Code: "BINANCE_FUNDING_FACT_HTTP", Method: http.MethodGet, Endpoint: "/fapi/v1/fundingRate", HTTPStatus: response.StatusCode,
			Retryable: response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500,
		}
	}
	body := &fundingFactResponseReader{reader: response.Body}
	if err := json.NewDecoder(body).Decode(&rows); err != nil {
		if ctx.Err() != nil {
			return adapter.FundingFact{}, ctx.Err()
		}
		if body.readErr != nil {
			return adapter.FundingFact{}, binanceTransportError(http.MethodGet, "/fapi/v1/fundingRate", adapter.ParsedCredential{}, body.readErr)
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return adapter.FundingFact{}, binanceTransportError(http.MethodGet, "/fapi/v1/fundingRate", adapter.ParsedCredential{}, err)
		}
		return adapter.FundingFact{}, fmt.Errorf("decode binance Funding fact: %w", err)
	}
	if len(rows) == 0 || rows[0].FundingTime != request.FundingTime.UTC().UnixMilli() ||
		strings.ToUpper(strings.TrimSpace(rows[0].Symbol)) != symbol {
		return adapter.FundingFact{}, fmt.Errorf("binance Funding fact not found at exact settlement time")
	}
	if _, err := parseSignedExactDecimal(rows[0].FundingRate, "funding rate"); err != nil {
		return adapter.FundingFact{}, err
	}
	markPrice, err := parseSignedExactDecimal(rows[0].MarkPrice, "mark price")
	if err != nil || markPrice.Sign() <= 0 {
		return adapter.FundingFact{}, fmt.Errorf("invalid mark price")
	}
	fact := adapter.FundingFact{
		Symbol: symbol, FundingTime: request.FundingTime.UTC(),
		FundingRateDecimal: rows[0].FundingRate, MarkPriceDecimal: rows[0].MarkPrice, SettlementAsset: "USDT",
	}
	if len(rows) > 1 && strings.ToUpper(strings.TrimSpace(rows[1].Symbol)) == symbol && rows[1].FundingTime > rows[0].FundingTime {
		next := time.UnixMilli(rows[1].FundingTime).UTC()
		fact.NextFundingTime = &next
	}
	return fact, nil
}
