package binance

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
)

func TestBinanceDemoPerpFactoryProvidesAllPhase2Capabilities(t *testing.T) {
	factory := NewFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, nil)

	assertCapability(t, factory.CredentialValidator)
	assertCapability(t, factory.PortfolioSnapshotReader)
	assertCapability(t, factory.SymbolRulesReader)
	assertCapability(t, factory.FuturesLeverageManager)
	assertCapability(t, factory.OrderExecutor)
	assertCapability(t, factory.OrderCapabilityProvider)
	assertCapability(t, factory.OrderStateReader)
	assertCapability(t, factory.OrderCanceller)
	assertCapability(t, factory.IncomeHistoryReader)
	assertCapability(t, factory.FundingSettlementCalculator)
}

func TestBinanceFundingCapabilitiesRespectRoute(t *testing.T) {
	tests := []struct {
		name                    string
		route                   adapter.Route
		wantIncomeHistoryReader bool
		wantCalculator          bool
	}{
		{
			name:                    "USDⓈ-M demo futures",
			route:                   adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
			wantIncomeHistoryReader: true,
			wantCalculator:          true,
		},
		{
			name:                    "USDⓈ-M live futures",
			route:                   adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentLive, Market: domain.MarketPerpetualFutures},
			wantIncomeHistoryReader: true,
			wantCalculator:          true,
		},
		{
			name:           "backtest futures",
			route:          adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketPerpetualFutures},
			wantCalculator: true,
		},
		{
			name:  "spot",
			route: adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			factory := NewFactory(tc.route, nil)
			if tc.route.Environment == domain.EnvironmentBacktest {
				factory = NewBacktestFactory(tc.route)
			}
			_, incomeErr := factory.IncomeHistoryReader()
			if (incomeErr == nil) != tc.wantIncomeHistoryReader {
				t.Fatalf("IncomeHistoryReader() error = %v, want available=%t", incomeErr, tc.wantIncomeHistoryReader)
			}
			_, calculatorErr := factory.FundingSettlementCalculator()
			if (calculatorErr == nil) != tc.wantCalculator {
				t.Fatalf("FundingSettlementCalculator() error = %v, want available=%t", calculatorErr, tc.wantCalculator)
			}
			if !tc.wantIncomeHistoryReader && !errors.Is(incomeErr, adapter.ErrCapabilityUnsupported) {
				t.Fatalf("IncomeHistoryReader() error = %v, want typed capability unsupported", incomeErr)
			}
			if !tc.wantCalculator && !errors.Is(calculatorErr, adapter.ErrCapabilityUnsupported) {
				t.Fatalf("FundingSettlementCalculator() error = %v, want typed capability unsupported", calculatorErr)
			}
		})
	}
}

func TestBinancePortfolioSnapshotReaderUsesConfiguredEndpoints(t *testing.T) {
	route := adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	factory := NewFactoryWithEndpoints(route, nil, Endpoints{
		RESTBaseURL: "http://mock-binance.local",
		WSBaseURL:   "ws://mock-binance.local",
	})

	reader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatalf("PortfolioSnapshotReader() error = %v", err)
	}
	portfolioReader, ok := reader.(portfolioSnapshotReader)
	if !ok {
		t.Fatalf("reader = %T, want portfolioSnapshotReader", reader)
	}
	clientValue := reflect.ValueOf(portfolioReader.client)
	if clientValue.Kind() != reflect.Ptr || clientValue.IsNil() {
		t.Fatalf("client = %T, want non-nil pointer client", portfolioReader.client)
	}
	futuresBase := clientValue.Elem().FieldByName("futuresBase").String()
	if futuresBase != "http://mock-binance.local" {
		t.Fatalf("futuresBase = %q, want configured mock endpoint", futuresBase)
	}
	spotBase := clientValue.Elem().FieldByName("spotBase").String()
	if spotBase != "http://mock-binance.local" {
		t.Fatalf("spotBase = %q, want configured mock endpoint", spotBase)
	}
}

func TestBinanceSpotFactoryProvidesOrderExecutorAndCapabilityProvider(t *testing.T) {
	factory := NewFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketSpot,
	}, nil)

	reader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatalf("PortfolioSnapshotReader() error = %v", err)
	}
	if _, ok := reader.(spotAccountReader); !ok {
		t.Fatalf("PortfolioSnapshotReader() = %T, want official spotAccountReader", reader)
	}
	assertCapability(t, factory.OrderExecutor)
	assertCapability(t, factory.OrderStateReader)
	assertCapability(t, factory.OrderCanceller)
	provider, err := factory.OrderCapabilityProvider()
	if err != nil {
		t.Fatalf("OrderCapabilityProvider() error = %v", err)
	}
	capability, err := provider.OrderCapability(context.Background(), adapter.ParsedCredential{})
	if err != nil {
		t.Fatalf("OrderCapability() error = %v", err)
	}
	if capability.Market != domain.MarketSpot {
		t.Fatalf("Market = %v, want spot", capability.Market)
	}
	if !capability.SupportsPostOnly || !capability.SupportsReduceOnly || capability.SupportsGTD {
		t.Fatalf("spot capability = %+v, want post_only/reduce_only platform support without GTD", capability)
	}
	assertContains(t, capability.OrderTypes, "MARKET")
	assertContains(t, capability.OrderTypes, "LIMIT")
	assertContains(t, capability.TimeInForce, "GTC")
	assertContains(t, capability.TimeInForce, "IOC")
	assertContains(t, capability.TimeInForce, "FOK")
}

func TestBinanceSpotSnapshotReaderWiresMetadataInDemoAndLive(t *testing.T) {
	for _, environment := range []domain.Environment{domain.EnvironmentDemo, domain.EnvironmentLive} {
		t.Run(environment.String(), func(t *testing.T) {
			factory := NewFactoryWithEndpoints(adapter.Route{
				Exchange: domain.ExchangeBinance, Environment: environment, Market: domain.MarketSpot,
			}, nil, Endpoints{RESTBaseURL: "http://spot.example"})
			reader, err := factory.PortfolioSnapshotReader()
			if err != nil {
				t.Fatalf("PortfolioSnapshotReader() error = %v", err)
			}
			accountReader, ok := reader.(spotAccountReader)
			if !ok {
				t.Fatalf("PortfolioSnapshotReader() = %T, want spotAccountReader", reader)
			}
			if accountReader.metadataReader == nil {
				t.Fatal("spotAccountReader metadataReader = nil")
			}
		})
	}
}

func TestSpotOnlyCredentialUsesOnlyOfficialSpotAccountAndMetadataEndpoints(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()
	route := adapter.Route{
		VenueID: 3, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	factory := NewFactoryWithEndpoints(route, nil, Endpoints{RESTBaseURL: server.URL})
	validator, err := factory.CredentialValidator()
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := validator.ValidateCredential(context.Background(), json.RawMessage(`{"api_key":"spot-only-key","api_secret":"spot-only-secret"}`))
	if err != nil {
		t.Fatal(err)
	}
	accountReader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := accountReader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID: 7, PortfolioID: 11, VenueID: route.VenueID,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market, Credential: parsed,
	}); err != nil {
		t.Fatal(err)
	}
	metadataReader, err := factory.SpotSymbolRulesSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := metadataReader.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Credential: parsed, Symbols: []string{"BTCUSDT"},
	}); err != nil {
		t.Fatal(err)
	}
	if mock.Count(http.MethodGet, "/api/v3/account") != 1 || mock.Count(http.MethodGet, "/api/v3/exchangeInfo") != 1 {
		t.Fatalf("Spot calls account=%d exchangeInfo=%d", mock.Count(http.MethodGet, "/api/v3/account"), mock.Count(http.MethodGet, "/api/v3/exchangeInfo"))
	}
	for _, path := range []string{"/fapi/v1/account", "/fapi/v1/exchangeInfo"} {
		if calls := mock.Count(http.MethodGet, path); calls != 0 {
			t.Fatalf("unexpected Futures endpoint %s calls=%d", path, calls)
		}
	}
}

func TestSpotBacktestFactoryPerformsNoNetworkIO(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	defer server.Close()
	t.Setenv("BINANCE_SPOT_REST_BASE_URL", server.URL)
	route := adapter.Route{
		VenueID: 3, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentBacktest, Market: domain.MarketSpot,
	}
	factory := NewBacktestFactory(route)
	metadataReader, err := factory.SpotSymbolRulesSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := metadataReader.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Symbols: []string{"BTCUSDT"},
	}); err != nil {
		t.Fatal(err)
	}
	accountReader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := accountReader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID: 7, PortfolioID: 11, VenueID: route.VenueID,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
	}); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("Backtest network requests=%d, want 0", got)
	}
}

func TestBinanceFuturesOrderCapabilityIncludesAdvancedNativeSemantics(t *testing.T) {
	factory := NewFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, nil)

	provider, err := factory.OrderCapabilityProvider()
	if err != nil {
		t.Fatalf("OrderCapabilityProvider() error = %v", err)
	}
	capability, err := provider.OrderCapability(context.Background(), adapter.ParsedCredential{})
	if err != nil {
		t.Fatalf("OrderCapability() error = %v", err)
	}
	if !capability.SupportsPostOnly || !capability.SupportsGTD || !capability.SupportsReduceOnly {
		t.Fatalf("futures capability = %+v, want post_only/GTD/reduce_only support", capability)
	}
	assertContains(t, capability.TimeInForce, "GTD")
}

func TestBinanceBacktestOrderCapabilityKeepsGTDUnsupported(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})

	provider, err := factory.OrderCapabilityProvider()
	if err != nil {
		t.Fatalf("OrderCapabilityProvider() error = %v", err)
	}
	capability, err := provider.OrderCapability(context.Background(), adapter.ParsedCredential{})
	if err != nil {
		t.Fatalf("OrderCapability() error = %v", err)
	}
	if capability.SupportsGTD {
		t.Fatalf("SupportsGTD = true, want false until simulated expiry exists")
	}
	if contains(capability.TimeInForce, "GTD") {
		t.Fatalf("TimeInForce = %v, want no GTD for backtest", capability.TimeInForce)
	}
}

func TestBinanceBacktestSymbolRulesReaderIsLocalNoop(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})

	reader, err := factory.SymbolRulesReader()
	if err != nil {
		t.Fatalf("SymbolRulesReader() error = %v", err)
	}
	rules, err := reader.ReadSymbolRules(context.Background(), adapter.SymbolRulesRequest{Symbols: []string{"ETHUSDT"}})
	if err != nil {
		t.Fatalf("ReadSymbolRules() error = %v", err)
	}
	if len(rules.Symbols) != 1 || rules.Symbols[0].Symbol != "ETHUSDT" {
		t.Fatalf("rules = %+v, want local backtest rule for ETHUSDT", rules.Symbols)
	}
	if rules.Symbols[0].StepSize != 0 || rules.Symbols[0].TickSize != 0 || rules.Symbols[0].MinNotional != 0 {
		t.Fatalf("rules = %+v, want symbol existence only without synthetic exchange constraints", rules.Symbols[0])
	}
}

func TestBinanceBacktestFactoryUsesSimulatedExecutor(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})
	exec, err := factory.OrderExecutor()
	if err != nil {
		t.Fatalf("OrderExecutor() error = %v", err)
	}

	result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		PositionSide:     "BOTH",
		OrderType:        "MARKET",
		QtyDecimal:       "0.5",
		MarkPriceDecimal: "2000",
		ClientOrderID:    "client-1",
	})
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v", err)
	}
	if result.Status != "FILLED" {
		t.Fatalf("PlaceOrder() status = %q, want FILLED", result.Status)
	}
	if result.ExchangeOrderID == "" {
		t.Fatal("PlaceOrder() ExchangeOrderID is empty")
	}
}

func TestBinanceBacktestMarketOrderPreservesFeeAndSlippage(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})
	exec, err := factory.OrderExecutor()
	if err != nil {
		t.Fatalf("OrderExecutor() error = %v", err)
	}

	result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		PositionSide:     "BOTH",
		OrderType:        "MARKET",
		QtyDecimal:       "0.5",
		MarkPriceDecimal: "2000",
		DefaultFeeRate:   0.001,
		SlippageBps:      10,
		ClientOrderID:    "client-market-cost",
	})
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v", err)
	}
	if result.AvgPriceDecimal != "2002.00000000" {
		t.Fatalf("avg_price_decimal = %s, want slippage-adjusted 2002.00000000", result.AvgPriceDecimal)
	}
	if len(result.Fills) != 1 {
		t.Fatalf("fills = %d, want 1", len(result.Fills))
	}
	if result.Fills[0].FeeDecimal != "1.001" {
		t.Fatalf("fee_decimal = %s, want 1.001", result.Fills[0].FeeDecimal)
	}
}

func TestBinanceBacktestLimitOrderRemainsOpenWhenMarkDoesNotTouch(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})
	exec, err := factory.OrderExecutor()
	if err != nil {
		t.Fatalf("OrderExecutor() error = %v", err)
	}

	price := "19.885"
	result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		PortfolioID:      38,
		VenueID:          1,
		Exchange:         domain.ExchangeBinance,
		Environment:      domain.EnvironmentBacktest,
		Market:           domain.MarketPerpetualFutures,
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		PositionSide:     "BOTH",
		OrderType:        "LIMIT",
		TimeInForce:      "GTC",
		QtyDecimal:       "0.004",
		PriceDecimal:     &price,
		MarkPriceDecimal: "1988.5",
		ClientOrderID:    "client-limit-open",
	})
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v", err)
	}
	if result.Status != "NEW" {
		t.Fatalf("status = %q, want NEW (result=%+v)", result.Status, result)
	}
	if result.ExecutedQtyDecimal != "0" || result.RemainingQtyDecimal != "0.004" || len(result.Fills) != 0 {
		t.Fatalf("result = %+v, want open order without fills", result)
	}
	if result.PriceDecimal == nil || *result.PriceDecimal != price {
		t.Fatalf("price_decimal = %v, want %s", result.PriceDecimal, price)
	}
}

func TestBinanceBacktestLimitOrderPreservesFeeWhenFilled(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})
	exec, err := factory.OrderExecutor()
	if err != nil {
		t.Fatalf("OrderExecutor() error = %v", err)
	}

	price := "3000"
	result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		PositionSide:     "BOTH",
		OrderType:        "LIMIT",
		TimeInForce:      "GTC",
		QtyDecimal:       "0.2",
		PriceDecimal:     &price,
		MarkPriceDecimal: "2999",
		DefaultFeeRate:   0.001,
		ClientOrderID:    "client-limit-cost",
	})
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v", err)
	}
	if result.Status != "FILLED" {
		t.Fatalf("status = %q, want FILLED", result.Status)
	}
	if len(result.Fills) != 1 {
		t.Fatalf("fills = %d, want 1", len(result.Fills))
	}
	if result.Fills[0].FeeDecimal != "0.6" {
		t.Fatalf("fee_decimal = %s, want 0.6", result.Fills[0].FeeDecimal)
	}
}

func TestBinanceBacktestGTDStillFailsClosed(t *testing.T) {
	factory := NewBacktestFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	})
	exec, err := factory.OrderExecutor()
	if err != nil {
		t.Fatalf("OrderExecutor() error = %v", err)
	}

	price := "3000"
	result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		Symbol:           "ETHUSDT",
		Side:             "BUY",
		OrderType:        "LIMIT",
		TimeInForce:      "GTD",
		QtyDecimal:       "0.2",
		PriceDecimal:     &price,
		MarkPriceDecimal: "2999",
	})
	if err != nil {
		t.Fatalf("PlaceOrder() error = %v", err)
	}
	if result.Status != "FAILED" {
		t.Fatalf("status = %q, want FAILED", result.Status)
	}
	if !strings.Contains(result.ErrorMessage, "time_in_force=GTD") {
		t.Fatalf("error = %q, want to contain time_in_force=GTD", result.ErrorMessage)
	}
}

func TestBinanceCredentialValidatorRejectsMissingSecret(t *testing.T) {
	validator, err := NewFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}, nil).CredentialValidator()
	if err != nil {
		t.Fatalf("CredentialValidator() error = %v", err)
	}

	_, err = validator.ValidateCredential(context.Background(), json.RawMessage(`{"api_key":"key-only"}`))
	if err == nil {
		t.Fatal("ValidateCredential() error = nil, want error")
	}
	if !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("ValidateCredential() error = %v, want ErrInvalidCredential", err)
	}
}

func TestBinanceFactoryRejectsUnsupportedMarkets(t *testing.T) {
	factory := NewFactory(adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketDeliveryFutures,
	}, nil)

	_, err := factory.OrderExecutor()
	if !errors.Is(err, adapter.ErrCapabilityUnsupported) {
		t.Fatalf("OrderExecutor() error = %v, want capability unsupported", err)
	}
}

func TestBinanceSymbolRulesParseExchangeInfoFilters(t *testing.T) {
	rules, err := parseSymbolRules([]byte(`{
		"symbols": [{
			"symbol": "ETHUSDT",
			"filters": [
				{"filterType":"PRICE_FILTER","tickSize":"0.01000000"},
				{"filterType":"LOT_SIZE","minQty":"0.001","stepSize":"0.001"},
				{"filterType":"MIN_NOTIONAL","notional":"5"}
			]
		}]
	}`), []string{"ETHUSDT"})
	if err != nil {
		t.Fatalf("parseSymbolRules() error = %v", err)
	}
	if len(rules.Symbols) != 1 {
		t.Fatalf("len(Symbols) = %d, want 1", len(rules.Symbols))
	}
	rule := rules.Symbols[0]
	if rule.TickSize != 0.01 || rule.StepSize != 0.001 || rule.MinQty != 0.001 || rule.MinNotional != 5 {
		t.Fatalf("rule = %+v, want parsed non-zero filters", rule)
	}
}

func TestLegacyOrderResultPreservesRecoverabilityFlags(t *testing.T) {
	price := "100.00000000"
	result := fromOrderExecutorResult(orderexecutor.OrderResult{
		Symbol: "ETHUSDT", Status: "FILLED", FillPending: true,
		OrigQtyDecimal: "1.00000000", ExecutedQtyDecimal: "1.00000000", RemainingQtyDecimal: "0.00000000",
		AvgPriceDecimal: "100.00000000", PriceDecimal: &price, CumulativeQuoteQtyDecimal: "100.00000000",
		Fills: []orderexecutor.FillResult{
			{ExchangeTradeID: "t1", QtyDecimal: "1.00000000", FillPriceDecimal: "100.00000000",
				QuoteQtyDecimal: "100.00000000", FeeDecimal: "0.00100000", FeeAsset: "BNB", FeeMissing: true},
		},
	})

	if !result.FillPending {
		t.Fatal("FillPending = false, want true")
	}
	if len(result.Fills) != 1 || !result.Fills[0].FeeMissing {
		t.Fatalf("fills = %+v, want FeeMissing preserved", result.Fills)
	}
	if result.OrigQtyDecimal != "1.00000000" || result.CumulativeQuoteQtyDecimal != "100.00000000" ||
		result.PriceDecimal == nil || *result.PriceDecimal != price || result.Fills[0].QtyDecimal != "1.00000000" ||
		result.Fills[0].QuoteQtyDecimal != "100.00000000" || result.Fills[0].FeeDecimal != "0.00100000" || result.Fills[0].FeeAsset != "BNB" {
		t.Fatalf("exact legacy result was dropped: %+v", result)
	}
}

func assertContains(t *testing.T, got []string, want string) {
	t.Helper()
	if !contains(got, want) {
		t.Fatalf("%v does not contain %q", got, want)
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func assertCapability[T any](t *testing.T, build func() (T, error)) {
	t.Helper()
	capability, err := build()
	if err != nil {
		t.Fatalf("capability error = %v", err)
	}
	var zero T
	if any(capability) == any(zero) {
		t.Fatal("capability is zero")
	}
}

func ptr(v float64) *float64 {
	return &v
}
