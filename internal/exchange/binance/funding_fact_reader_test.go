package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestFundingFactReaderReturnsExactFactAtRealSettlementTime(t *testing.T) {
	fundingTime := time.UnixMilli(1710000000000).UTC()
	nextTime := time.UnixMilli(1710028800000).UTC()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/fapi/v1/fundingRate" {
			t.Fatalf("path = %q", req.URL.Path)
		}
		query := req.URL.Query()
		if query.Get("symbol") != "BTCUSDT" || query.Get("startTime") != "1710000000000" || query.Get("limit") != "2" {
			t.Fatalf("query = %v", query)
		}
		_, _ = w.Write([]byte(`[
          {"symbol":"BTCUSDT","fundingTime":1710000000000,"fundingRate":"-0.000000000000000123","markPrice":"9007199254740993.000000000000000001"},
          {"symbol":"BTCUSDT","fundingTime":1710028800000,"fundingRate":"0.0001","markPrice":"50000.1"}
        ]`))
	}))
	defer server.Close()

	route := adapter.Route{VenueID: 31, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).FundingFactReader()
	if err != nil {
		t.Fatalf("FundingFactReader: %v", err)
	}
	fact, err := reader.ReadFundingFact(context.Background(), adapter.FundingFactRequest{
		Route: route, Symbol: "btcusdt", FundingTime: fundingTime,
	})
	if err != nil {
		t.Fatalf("ReadFundingFact: %v", err)
	}
	if fact.Symbol != "BTCUSDT" || !fact.FundingTime.Equal(fundingTime) ||
		fact.FundingRateDecimal != "-0.000000000000000123" ||
		fact.MarkPriceDecimal != "9007199254740993.000000000000000001" || fact.SettlementAsset != "USDT" {
		t.Fatalf("fact lost exact values: %+v", fact)
	}
	if fact.NextFundingTime == nil || !fact.NextFundingTime.Equal(nextTime) {
		t.Fatalf("next funding time = %v", fact.NextFundingTime)
	}
}

func TestFundingFactReaderFailsClosedWhenSettlementTimeIsMissing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","fundingTime":1710000000001,"fundingRate":"0.0001","markPrice":"2000"}]`))
	}))
	defer server.Close()
	route := adapter.Route{VenueID: 31, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures}
	reader, err := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL}).FundingFactReader()
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.ReadFundingFact(context.Background(), adapter.FundingFactRequest{
		Route: route, Symbol: "ETHUSDT", FundingTime: time.UnixMilli(1710000000000).UTC(),
	})
	if err == nil {
		t.Fatal("missing exact settlement fact was accepted")
	}
}
