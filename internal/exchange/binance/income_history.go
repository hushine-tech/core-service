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

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const binanceFundingFeeIncomeType = "FUNDING_FEE"

type incomeHistoryReader struct {
	baseURL    string
	httpClient *http.Client
}

func (r incomeHistoryReader) ListIncome(ctx context.Context, req adapter.IncomeHistoryRequest) (adapter.IncomeHistoryPage, error) {
	if err := validateIncomeHistoryRequest(req); err != nil {
		return adapter.IncomeHistoryPage{}, err
	}
	limit := req.Limit
	if limit < 1 {
		limit = 1
	}
	if limit > 1000 {
		limit = 1000
	}
	params := url.Values{}
	params.Set("incomeType", binanceFundingFeeIncomeType)
	params.Set("startTime", strconv.FormatInt(req.StartTime.UTC().UnixMilli(), 10))
	params.Set("endTime", strconv.FormatInt(req.EndTime.UTC().UnixMilli(), 10))
	params.Set("page", strconv.Itoa(req.Page))
	params.Set("limit", strconv.Itoa(limit))
	client := futuresLeverageManager{baseURL: r.baseURL, httpClient: r.httpClient}
	body, status, err := client.signedRequest(ctx, http.MethodGet, "/fapi/v1/income", params, req.Credential)
	if err != nil {
		return adapter.IncomeHistoryPage{}, err
	}
	if status != http.StatusOK {
		return adapter.IncomeHistoryPage{}, binanceStatusError(http.MethodGet, "/fapi/v1/income", status, body, req.Credential)
	}
	var rows []json.RawMessage
	if err := json.Unmarshal(body, &rows); err != nil {
		return adapter.IncomeHistoryPage{}, fmt.Errorf("decode binance Income History response: %w", err)
	}
	records := make([]adapter.IncomeRecord, 0, len(rows))
	for index, row := range rows {
		record, err := parseIncomeRecord(row)
		if err != nil {
			return adapter.IncomeHistoryPage{}, fmt.Errorf("decode binance Income History row %d: %w", index, err)
		}
		records = append(records, record)
	}
	return adapter.IncomeHistoryPage{
		Records: records,
		Page:    req.Page,
		HasMore: len(records) == limit,
	}, nil
}

func validateIncomeHistoryRequest(req adapter.IncomeHistoryRequest) error {
	if req.Route.Exchange != domain.ExchangeBinance || req.Route.Market != domain.MarketPerpetualFutures {
		return adapter.RouteUnsupported(req.Route)
	}
	if req.Route.Environment != domain.EnvironmentDemo && req.Route.Environment != domain.EnvironmentLive {
		return adapter.RouteUnsupported(req.Route)
	}
	if req.Credential.Exchange != 0 && req.Credential.Exchange != req.Route.Exchange {
		return adapter.RouteMismatch(req.Route, "Income History credential exchange does not match route")
	}
	if req.Credential.Environment != 0 && req.Credential.Environment != req.Route.Environment {
		return adapter.RouteMismatch(req.Route, "Income History credential environment does not match route")
	}
	if strings.ToUpper(strings.TrimSpace(req.IncomeType)) != binanceFundingFeeIncomeType {
		return fmt.Errorf("binance Income History supports only %s", binanceFundingFeeIncomeType)
	}
	if req.StartTime.IsZero() || req.EndTime.IsZero() {
		return fmt.Errorf("binance Income History requires startTime and endTime")
	}
	if req.StartTime.After(req.EndTime) {
		return fmt.Errorf("binance Income History startTime must not follow endTime")
	}
	if req.Page < 1 {
		return fmt.Errorf("binance Income History page must be at least 1")
	}
	return nil
}

func parseIncomeRecord(raw json.RawMessage) (adapter.IncomeRecord, error) {
	var row struct {
		Symbol     string          `json:"symbol"`
		IncomeType string          `json:"incomeType"`
		Income     string          `json:"income"`
		Asset      string          `json:"asset"`
		Time       *int64          `json:"time"`
		TranID     json.RawMessage `json:"tranId"`
	}
	if err := json.Unmarshal(raw, &row); err != nil {
		return adapter.IncomeRecord{}, err
	}
	if strings.ToUpper(strings.TrimSpace(row.IncomeType)) != binanceFundingFeeIncomeType {
		return adapter.IncomeRecord{}, fmt.Errorf("unexpected incomeType %q", row.IncomeType)
	}
	income := strings.TrimSpace(row.Income)
	if _, err := parseSignedExactDecimal(income, "income"); err != nil {
		return adapter.IncomeRecord{}, err
	}
	transactionID, err := rawBinanceIntegerText(row.TranID, "tranId")
	if err != nil {
		return adapter.IncomeRecord{}, err
	}
	if row.Time == nil || *row.Time <= 0 {
		return adapter.IncomeRecord{}, fmt.Errorf("invalid Income History time")
	}
	asset := strings.ToUpper(strings.TrimSpace(row.Asset))
	if asset == "" {
		return adapter.IncomeRecord{}, fmt.Errorf("Income History asset is required")
	}
	return adapter.IncomeRecord{
		ExternalTransactionID: transactionID,
		IncomeType:            binanceFundingFeeIncomeType,
		Symbol:                strings.ToUpper(strings.TrimSpace(row.Symbol)),
		Asset:                 asset,
		SignedAmountDecimal:   income,
		OccurredAt:            time.UnixMilli(*row.Time).UTC(),
		RawPayload:            append(json.RawMessage(nil), raw...),
	}, nil
}

func rawBinanceIntegerText(raw json.RawMessage, field string) (string, error) {
	text := strings.TrimSpace(string(raw))
	if len(text) >= 2 && text[0] == '"' && text[len(text)-1] == '"' {
		var decoded string
		if err := json.Unmarshal(raw, &decoded); err != nil {
			return "", fmt.Errorf("invalid %s", field)
		}
		text = strings.TrimSpace(decoded)
	}
	if text == "" {
		return "", fmt.Errorf("%s is required", field)
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return "", fmt.Errorf("invalid %s", field)
		}
	}
	return text, nil
}
