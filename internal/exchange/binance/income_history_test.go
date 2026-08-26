package binance

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
)

func TestIncomeHistoryPreservesExactSignedFactsAndSendsPagingBounds(t *testing.T) {
	mock := mockserver.New()
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{
		Rows: []mockserver.BinanceIncome{
			{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-0.000000000000000123", Asset: "USDT", Time: time.UnixMilli(1710000000000).UTC(), TranID: "900719925474099312345"},
			{Symbol: "ETHUSDT", IncomeType: "FUNDING_FEE", Income: "0.010000000000000001", Asset: "USDT", Time: time.UnixMilli(1710000001000).UTC(), TranID: "900719925474099312345"},
		},
	})
	server := mock.StartHTTP(t)
	defer server.Close()

	route := incomeRouteForTest(domain.EnvironmentDemo)
	factory := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL})
	reader, err := factory.IncomeHistoryReader()
	if err != nil {
		t.Fatalf("IncomeHistoryReader: %v", err)
	}
	start := time.UnixMilli(1709999999000).UTC()
	end := time.UnixMilli(1710000002000).UTC()
	page, err := reader.ListIncome(context.Background(), adapter.IncomeHistoryRequest{
		Route: route, Credential: incomeCredentialForTest(), IncomeType: "FUNDING_FEE",
		StartTime: start, EndTime: end, Page: 2, Limit: 5000,
	})
	if err != nil {
		t.Fatalf("ListIncome: %v", err)
	}
	if len(page.Records) != 2 || page.Page != 2 || page.HasMore {
		t.Fatalf("page = %#v", page)
	}
	first := page.Records[0]
	if first.ExternalTransactionID != "900719925474099312345" || first.IncomeType != "FUNDING_FEE" ||
		first.SignedAmountDecimal != "-0.000000000000000123" || first.Symbol != "BTCUSDT" || first.Asset != "USDT" ||
		!first.OccurredAt.Equal(time.UnixMilli(1710000000000).UTC()) {
		t.Fatalf("first record lost exact Income facts: %#v", first)
	}
	if !strings.Contains(string(first.RawPayload), `"tranId":900719925474099312345`) ||
		!strings.Contains(string(first.RawPayload), `"income":"-0.000000000000000123"`) {
		t.Fatalf("raw payload = %s", first.RawPayload)
	}
	record, ok := mock.LastRequest("/fapi/v1/income")
	if !ok {
		t.Fatal("mock did not record Income History request")
	}
	if record.Method != http.MethodGet || record.Params.Get("startTime") != "1709999999000" ||
		record.Params.Get("endTime") != "1710000002000" || record.Params.Get("page") != "2" ||
		record.Params.Get("limit") != "1000" || record.Params.Get("incomeType") != "FUNDING_FEE" ||
		record.Params.Get("timestamp") == "" || record.Params.Get("signature") == "" {
		t.Fatalf("Income History request params = %v", record.Params)
	}
}

func TestIncomeHistoryMarksFullBinancePageAsHavingMore(t *testing.T) {
	mock := mockserver.New()
	rows := make([]mockserver.BinanceIncome, 1000)
	for i := range rows {
		rows[i] = mockserver.BinanceIncome{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "0", Asset: "USDT", Time: time.UnixMilli(1710000000000 + int64(i)).UTC(), TranID: "42"}
	}
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Rows: rows})
	server := mock.StartHTTP(t)
	defer server.Close()
	route := incomeRouteForTest(domain.EnvironmentLive)
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).IncomeHistoryReader()
	if err != nil {
		t.Fatal(err)
	}
	page, err := reader.ListIncome(context.Background(), incomeRequestForTest(route, 1, 1000))
	if err != nil {
		t.Fatalf("ListIncome: %v", err)
	}
	if len(page.Records) != 1000 || !page.HasMore {
		t.Fatalf("records=%d HasMore=%t, want 1000/true", len(page.Records), page.HasMore)
	}
}

func TestIncomeHistoryClampsLimitBelowOne(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()
	route := incomeRouteForTest(domain.EnvironmentDemo)
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).IncomeHistoryReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ListIncome(context.Background(), incomeRequestForTest(route, 1, 0)); err != nil {
		t.Fatalf("ListIncome: %v", err)
	}
	record, ok := mock.LastRequest("/fapi/v1/income")
	if !ok || record.Params.Get("limit") != "1" {
		t.Fatalf("limit = %q ok=%t, want clamped lower bound 1", record.Params.Get("limit"), ok)
	}
}

func TestIncomeHistoryClassifiesRetryableAndTerminalFailures(t *testing.T) {
	mock := mockserver.New()
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Status: http.StatusTooManyRequests, RetryAfter: "7"})
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Status: http.StatusServiceUnavailable})
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{Status: http.StatusUnauthorized})
	server := mock.StartHTTP(t)
	defer server.Close()
	route := incomeRouteForTest(domain.EnvironmentDemo)
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).IncomeHistoryReader()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name          string
		wantStatus    int
		wantRetryable bool
	}{
		{name: "429", wantStatus: http.StatusTooManyRequests, wantRetryable: true},
		{name: "5xx", wantStatus: http.StatusServiceUnavailable, wantRetryable: true},
		{name: "invalid credentials", wantStatus: http.StatusUnauthorized, wantRetryable: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, callErr := reader.ListIncome(context.Background(), incomeRequestForTest(route, 1, 1000))
			var typed adapter.Error
			if !errors.As(callErr, &typed) || typed.HTTPStatus != tc.wantStatus || typed.Retryable != tc.wantRetryable {
				t.Fatalf("error = %#v, want typed status=%d retryable=%t", callErr, tc.wantStatus, tc.wantRetryable)
			}
		})
	}

	bad := incomeRequestForTest(route, 1, 1000)
	bad.Credential = adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key"}}
	_, err = reader.ListIncome(context.Background(), bad)
	if !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("missing secret error = %v, want terminal ErrInvalidCredential", err)
	}
}

func TestIncomeHistoryValidatesRouteBoundsAndMalformedRows(t *testing.T) {
	mock := mockserver.New()
	mock.EnqueueIncomePage(mockserver.BinanceIncomePage{RawRows: [][]byte{[]byte(`{"symbol":"BTCUSDT","incomeType":"FUNDING_FEE","income":true,"asset":"USDT","time":1710000000000,"tranId":1}`)}})
	server := mock.StartHTTP(t)
	defer server.Close()
	route := incomeRouteForTest(domain.EnvironmentDemo)
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).IncomeHistoryReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ListIncome(context.Background(), incomeRequestForTest(route, 1, 1000)); err == nil {
		t.Fatal("malformed Income row was accepted")
	}

	tests := []struct {
		name   string
		mutate func(*adapter.IncomeHistoryRequest)
	}{
		{name: "Spot", mutate: func(req *adapter.IncomeHistoryRequest) { req.Route.Market = domain.MarketSpot }},
		{name: "Backtest", mutate: func(req *adapter.IncomeHistoryRequest) { req.Route.Environment = domain.EnvironmentBacktest }},
		{name: "missing start", mutate: func(req *adapter.IncomeHistoryRequest) { req.StartTime = time.Time{} }},
		{name: "missing end", mutate: func(req *adapter.IncomeHistoryRequest) { req.EndTime = time.Time{} }},
		{name: "reversed bounds", mutate: func(req *adapter.IncomeHistoryRequest) { req.StartTime = req.EndTime.Add(time.Millisecond) }},
		{name: "invalid page", mutate: func(req *adapter.IncomeHistoryRequest) { req.Page = 0 }},
		{name: "wrong income type", mutate: func(req *adapter.IncomeHistoryRequest) { req.IncomeType = "COMMISSION" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := incomeRequestForTest(route, 1, 1000)
			tc.mutate(&req)
			if _, err := reader.ListIncome(context.Background(), req); err == nil {
				t.Fatal("invalid Income History request was accepted")
			}
		})
	}
}

func incomeRouteForTest(environment domain.Environment) adapter.Route {
	return adapter.Route{VenueID: 31, Exchange: domain.ExchangeBinance, Environment: environment, Market: domain.MarketPerpetualFutures}
}

func incomeCredentialForTest() adapter.ParsedCredential {
	return adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}}
}

func incomeRequestForTest(route adapter.Route, page, limit int) adapter.IncomeHistoryRequest {
	return adapter.IncomeHistoryRequest{
		Route: route, Credential: incomeCredentialForTest(), IncomeType: "FUNDING_FEE",
		StartTime: time.UnixMilli(1709999999000).UTC(), EndTime: time.UnixMilli(1710000002000).UTC(), Page: page, Limit: limit,
	}
}
