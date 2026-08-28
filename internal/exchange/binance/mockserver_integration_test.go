package binance

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/logger"
)

func TestBinanceFactoryMockCapturesOrderConditionCombinations(t *testing.T) {
	futureGoodTill := time.Now().UTC().Add(time.Hour)
	limitPrice := "2000"
	cases := []struct {
		name            string
		market          domain.Market
		side            string
		orderType       string
		timeInForce     string
		postOnly        bool
		reduceOnly      bool
		price           *string
		goodTillDate    *time.Time
		path            string
		wantType        string
		wantTimeInForce string
		wantReduceOnly  string
		wantGTD         bool
	}{
		{
			name:            "spot GTC passes GTC",
			market:          domain.MarketSpot,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "GTC",
			price:           &limitPrice,
			path:            "/api/v3/order",
			wantType:        "LIMIT",
			wantTimeInForce: "GTC",
		},
		{
			name:            "spot IOC passes IOC",
			market:          domain.MarketSpot,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "IOC",
			price:           &limitPrice,
			path:            "/api/v3/order",
			wantType:        "LIMIT",
			wantTimeInForce: "IOC",
		},
		{
			name:            "spot FOK passes FOK",
			market:          domain.MarketSpot,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "FOK",
			price:           &limitPrice,
			path:            "/api/v3/order",
			wantType:        "LIMIT",
			wantTimeInForce: "FOK",
		},
		{
			name:        "spot post-only maps to LIMIT_MAKER",
			market:      domain.MarketSpot,
			side:        "SELL",
			orderType:   "LIMIT",
			timeInForce: "GTC",
			postOnly:    true,
			price:       &limitPrice,
			path:        "/api/v3/order",
			wantType:    "LIMIT_MAKER",
		},
		{
			name:            "futures GTC passes GTC",
			market:          domain.MarketPerpetualFutures,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "GTC",
			price:           &limitPrice,
			path:            "/fapi/v1/order",
			wantType:        "LIMIT",
			wantTimeInForce: "GTC",
		},
		{
			name:            "futures post-only maps to GTX",
			market:          domain.MarketPerpetualFutures,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "GTC",
			postOnly:        true,
			price:           &limitPrice,
			path:            "/fapi/v1/order",
			wantType:        "LIMIT",
			wantTimeInForce: "GTX",
		},
		{
			name:           "futures reduce-only passes reduceOnly",
			market:         domain.MarketPerpetualFutures,
			side:           "SELL",
			orderType:      "MARKET",
			reduceOnly:     true,
			path:           "/fapi/v1/order",
			wantType:       "MARKET",
			wantReduceOnly: "true",
		},
		{
			name:       "spot reduce-only sell is platform-only",
			market:     domain.MarketSpot,
			side:       "SELL",
			orderType:  "MARKET",
			reduceOnly: true,
			path:       "/api/v3/order",
			wantType:   "MARKET",
		},
		{
			name:            "futures GTD passes goodTillDate",
			market:          domain.MarketPerpetualFutures,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "GTD",
			price:           &limitPrice,
			goodTillDate:    &futureGoodTill,
			path:            "/fapi/v1/order",
			wantType:        "LIMIT",
			wantTimeInForce: "GTD",
			wantGTD:         true,
		},
		{
			name:            "futures IOC passes IOC",
			market:          domain.MarketPerpetualFutures,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "IOC",
			price:           &limitPrice,
			path:            "/fapi/v1/order",
			wantType:        "LIMIT",
			wantTimeInForce: "IOC",
		},
		{
			name:            "futures FOK passes FOK",
			market:          domain.MarketPerpetualFutures,
			side:            "BUY",
			orderType:       "LIMIT",
			timeInForce:     "FOK",
			price:           &limitPrice,
			path:            "/fapi/v1/order",
			wantType:        "LIMIT",
			wantTimeInForce: "FOK",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockserver.New()
			server := mock.StartHTTP(t)
			defer server.Close()
			mock.EnqueueScenario(mockserver.BinanceScenario{Status: "NEW"})
			route := adapter.Route{
				Exchange:    domain.ExchangeBinance,
				Environment: domain.EnvironmentDemo,
				Market:      tc.market,
			}
			factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{
				RESTBaseURL: server.URL,
				WSBaseURL:   "ws" + strings.TrimPrefix(server.URL, "http"),
			})
			exec, err := factory.OrderExecutor()
			if err != nil {
				t.Fatal(err)
			}
			result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
				PortfolioID:  1,
				VenueID:      2,
				Exchange:     domain.ExchangeBinance,
				Environment:  domain.EnvironmentDemo,
				Market:       tc.market,
				Symbol:       "ETHUSDT",
				Side:         tc.side,
				PositionSide: "BOTH",
				OrderType:    tc.orderType,
				TimeInForce:  tc.timeInForce,
				PostOnly:     tc.postOnly,
				ReduceOnly:   tc.reduceOnly,
				GoodTillDate: tc.goodTillDate,
				QtyDecimal:   "1",
				PriceDecimal: tc.price,
				Credential: adapter.ParsedCredential{Metadata: map[string]string{
					"api_key":    "key",
					"api_secret": "secret",
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != "NEW" {
				t.Fatalf("result status = %s, want NEW: %+v", result.Status, result)
			}
			record, ok := mock.LastRequest(tc.path)
			if !ok {
				t.Fatalf("missing mock request for %s", tc.path)
			}
			if got := record.Params.Get("type"); got != tc.wantType {
				t.Fatalf("type = %s, want %s; params=%v", got, tc.wantType, record.Params)
			}
			if got := record.Params.Get("timeInForce"); got != tc.wantTimeInForce {
				t.Fatalf("timeInForce = %s, want %s; params=%v", got, tc.wantTimeInForce, record.Params)
			}
			if got := record.Params.Get("reduceOnly"); got != tc.wantReduceOnly {
				t.Fatalf("reduceOnly = %s, want %s; params=%v", got, tc.wantReduceOnly, record.Params)
			}
			if tc.market == domain.MarketSpot {
				for _, futuresOnly := range []string{"positionSide", "reduceOnly", "closePosition", "leverage", "marginType"} {
					if got := record.Params.Get(futuresOnly); got != "" {
						t.Fatalf("Spot request leaked Futures field %s=%q; params=%v", futuresOnly, got, record.Params)
					}
				}
			}
			if tc.wantGTD && record.Params.Get("goodTillDate") == "" {
				t.Fatalf("goodTillDate missing; params=%v", record.Params)
			}
		})
	}
}

func TestBinanceFactoryMockMapsSpotAndFuturesOrderOutcomes(t *testing.T) {
	limitPrice := "2000"
	tests := []struct {
		name         string
		market       domain.Market
		scene        int
		orderType    string
		timeInForce  string
		postOnly     bool
		goodTillDate bool
		wantStatus   string
		wantExecuted float64
	}{
		{name: "spot market full fill", market: domain.MarketSpot, scene: 1, orderType: "MARKET", wantStatus: "FILLED", wantExecuted: 1},
		{name: "spot GTC full fill", market: domain.MarketSpot, scene: 1, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FILLED", wantExecuted: 1},
		{name: "spot IOC full fill", market: domain.MarketSpot, scene: 1, orderType: "LIMIT", timeInForce: "IOC", wantStatus: "FILLED", wantExecuted: 1},
		{name: "spot FOK full fill", market: domain.MarketSpot, scene: 1, orderType: "LIMIT", timeInForce: "FOK", wantStatus: "FILLED", wantExecuted: 1},
		{name: "spot post only rests", market: domain.MarketSpot, scene: 1, orderType: "LIMIT", timeInForce: "GTC", postOnly: true, wantStatus: "NEW", wantExecuted: 0},
		{name: "spot GTC partial remains open", market: domain.MarketSpot, scene: 2, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "PARTIALLY_FILLED", wantExecuted: 0.2},
		{name: "spot IOC partial expires", market: domain.MarketSpot, scene: 2, orderType: "LIMIT", timeInForce: "IOC", wantStatus: "EXPIRED", wantExecuted: 0.2},
		{name: "spot FOK expires without fill", market: domain.MarketSpot, scene: 2, orderType: "LIMIT", timeInForce: "FOK", wantStatus: "EXPIRED", wantExecuted: 0},
		{name: "spot post only would take expires", market: domain.MarketSpot, scene: 5, orderType: "LIMIT", timeInForce: "GTC", postOnly: true, wantStatus: "EXPIRED", wantExecuted: 0},
		{name: "spot GTC rests without liquidity", market: domain.MarketSpot, scene: 6, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "NEW", wantExecuted: 0},
		{name: "spot exchange rejection becomes failed", market: domain.MarketSpot, scene: 7, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FAILED", wantExecuted: 0},
		{name: "spot rate limit becomes failed", market: domain.MarketSpot, scene: 8, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FAILED", wantExecuted: 0},
		{name: "futures market full fill", market: domain.MarketPerpetualFutures, scene: 1, orderType: "MARKET", wantStatus: "FILLED", wantExecuted: 1},
		{name: "futures GTC full fill", market: domain.MarketPerpetualFutures, scene: 1, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FILLED", wantExecuted: 1},
		{name: "futures IOC full fill", market: domain.MarketPerpetualFutures, scene: 1, orderType: "LIMIT", timeInForce: "IOC", wantStatus: "FILLED", wantExecuted: 1},
		{name: "futures FOK full fill", market: domain.MarketPerpetualFutures, scene: 1, orderType: "LIMIT", timeInForce: "FOK", wantStatus: "FILLED", wantExecuted: 1},
		{name: "futures GTD full fill", market: domain.MarketPerpetualFutures, scene: 1, orderType: "LIMIT", timeInForce: "GTD", goodTillDate: true, wantStatus: "FILLED", wantExecuted: 1},
		{name: "futures post only rests", market: domain.MarketPerpetualFutures, scene: 1, orderType: "LIMIT", timeInForce: "GTC", postOnly: true, wantStatus: "NEW", wantExecuted: 0},
		{name: "futures GTC partial remains open", market: domain.MarketPerpetualFutures, scene: 2, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "PARTIALLY_FILLED", wantExecuted: 0.2},
		{name: "futures IOC partial expires", market: domain.MarketPerpetualFutures, scene: 2, orderType: "LIMIT", timeInForce: "IOC", wantStatus: "EXPIRED", wantExecuted: 0.2},
		{name: "futures FOK expires without fill", market: domain.MarketPerpetualFutures, scene: 2, orderType: "LIMIT", timeInForce: "FOK", wantStatus: "EXPIRED", wantExecuted: 0},
		{name: "futures post only would take expires", market: domain.MarketPerpetualFutures, scene: 5, orderType: "LIMIT", timeInForce: "GTC", postOnly: true, wantStatus: "EXPIRED", wantExecuted: 0},
		{name: "futures GTD rests without liquidity", market: domain.MarketPerpetualFutures, scene: 6, orderType: "LIMIT", timeInForce: "GTD", goodTillDate: true, wantStatus: "NEW", wantExecuted: 0},
		{name: "futures exchange rejection becomes failed", market: domain.MarketPerpetualFutures, scene: 7, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FAILED", wantExecuted: 0},
		{name: "futures rate limit becomes failed", market: domain.MarketPerpetualFutures, scene: 8, orderType: "LIMIT", timeInForce: "GTC", wantStatus: "FAILED", wantExecuted: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := mockserver.New()
			server := mock.StartHTTP(t)
			defer server.Close()
			setBinanceMockScene(t, server.URL, tt.scene)

			route := adapter.Route{
				Exchange:    domain.ExchangeBinance,
				Environment: domain.EnvironmentDemo,
				Market:      tt.market,
			}
			factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{RESTBaseURL: server.URL})
			exec, err := factory.OrderExecutor()
			if err != nil {
				t.Fatal(err)
			}
			req := adapter.OrderRequest{
				PortfolioID: 1,
				VenueID:     2,
				Exchange:    domain.ExchangeBinance,
				Environment: domain.EnvironmentDemo,
				Market:      tt.market,
				Symbol:      "ETHUSDT",
				Side:        "BUY",
				PositionSide: func() string {
					if tt.market == domain.MarketPerpetualFutures {
						return "BOTH"
					}
					return ""
				}(),
				OrderType:        tt.orderType,
				TimeInForce:      tt.timeInForce,
				PostOnly:         tt.postOnly,
				QtyDecimal:       "1",
				MarkPriceDecimal: limitPrice,
				Credential: adapter.ParsedCredential{Metadata: map[string]string{
					"api_key":    "key",
					"api_secret": "secret",
				}},
			}
			if tt.orderType == "LIMIT" {
				req.PriceDecimal = &limitPrice
			}
			if tt.goodTillDate {
				goodTillDate := time.Now().UTC().Add(time.Hour)
				req.GoodTillDate = &goodTillDate
			}

			result, err := exec.PlaceOrder(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			wantExecutedDecimal := strconv.FormatFloat(tt.wantExecuted, 'f', -1, 64)
			if result.Status != tt.wantStatus || result.ExecutedQtyDecimal != wantExecutedDecimal {
				t.Fatalf("result = status %s executed %s, want status %s executed %s; result=%+v", result.Status, result.ExecutedQtyDecimal, tt.wantStatus, wantExecutedDecimal, result)
			}
			if tt.wantStatus == "FAILED" && strings.TrimSpace(result.ErrorMessage) == "" {
				t.Fatalf("FAILED result must include an error message: %+v", result)
			}
		})
	}
}

func TestBinanceFactoryMockPropagatesSpotAndFuturesTimeout(t *testing.T) {
	for _, market := range []domain.Market{domain.MarketSpot, domain.MarketPerpetualFutures} {
		t.Run(market.String(), func(t *testing.T) {
			mock := mockserver.NewWithConfig(mockserver.Config{Scene9Delay: 50 * time.Millisecond})
			server := mock.StartHTTP(t)
			defer server.Close()
			setBinanceMockScene(t, server.URL, 9)

			route := adapter.Route{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: market}
			factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{RESTBaseURL: server.URL})
			exec, err := factory.OrderExecutor()
			if err != nil {
				t.Fatal(err)
			}
			price := "2000"
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
			defer cancel()
			_, err = exec.PlaceOrder(ctx, adapter.OrderRequest{
				PortfolioID:  1,
				VenueID:      2,
				Exchange:     domain.ExchangeBinance,
				Environment:  domain.EnvironmentDemo,
				Market:       market,
				Symbol:       "ETHUSDT",
				Side:         "BUY",
				PositionSide: "BOTH",
				OrderType:    "LIMIT",
				TimeInForce:  "GTC",
				QtyDecimal:   "1",
				PriceDecimal: &price,
				Credential: adapter.ParsedCredential{Metadata: map[string]string{
					"api_key":    "key",
					"api_secret": "secret",
				}},
			})
			if err == nil {
				t.Fatal("PlaceOrder error = nil, want timeout transport error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), "deadline") {
				t.Fatalf("PlaceOrder error = %q, want deadline error", err)
			}
		})
	}
}

func setBinanceMockScene(t *testing.T, baseURL string, scene int) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/mock/scene?scene="+strconv.Itoa(scene), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("set mock scene status = %d, want %d", resp.StatusCode, http.StatusAccepted)
	}
}

func TestBinanceFactoryReadsCompleteSpotRiskFactsFromMock(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()
	route := adapter.Route{VenueID: 2, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}
	factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{RESTBaseURL: server.URL})
	reader, err := factory.SpotRiskFactsReader()
	if err != nil {
		t.Fatal(err)
	}
	credential := adapter.ParsedCredential{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
		Metadata: map[string]string{"api_key": "key", "api_secret": "secret"},
	}
	facts, err := reader.ReadSpotRiskFacts(context.Background(), adapter.SpotRiskFactsRequest{
		VenueID: 2, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
		Market: domain.MarketSpot, Symbol: "BTCUSDT", Credential: credential,
	})
	if err != nil {
		t.Fatalf("ReadSpotRiskFacts: %v", err)
	}
	if facts.Rule.BaseAsset != "BTC" || facts.Rule.QuoteAsset != "USDT" || facts.ReferencePriceDecimal != "50000.00000000" {
		t.Fatalf("facts=%+v", facts)
	}
	if len(facts.AccountFilters.ExchangeFilters) != 1 || len(facts.AccountFilters.SymbolFilters) != 1 {
		t.Fatalf("account filters=%+v", facts.AccountFilters)
	}
	for _, path := range []string{"/api/v3/exchangeInfo", "/api/v3/myFilters", "/api/v3/openOrders", "/api/v3/referencePrice"} {
		if mock.Count(http.MethodGet, path) != 1 {
			t.Fatalf("%s calls=%d, want 1", path, mock.Count(http.MethodGet, path))
		}
	}
}

func TestBinanceFactoryPlacesOrderAndReceivesMockWSPartialFill(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()

	route := adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{
		RESTBaseURL: server.URL,
		WSBaseURL:   "ws" + strings.TrimPrefix(server.URL, "http"),
	})
	mock.EnqueueScenario(mockserver.BinanceScenario{
		Market:       domain.MarketPerpetualFutures,
		Symbol:       "ETHUSDT",
		Side:         "BUY",
		PositionSide: "LONG",
		OrderType:    "LIMIT",
		TimeInForce:  "GTC",
		OrigQty:      1,
		Price:        2000,
		Status:       "NEW",
	})

	exec, err := factory.OrderExecutor()
	if err != nil {
		t.Fatal(err)
	}
	price := "2000"
	result, err := exec.PlaceOrder(context.Background(), adapter.OrderRequest{
		PortfolioID:   1,
		VenueID:       2,
		Exchange:      domain.ExchangeBinance,
		Environment:   domain.EnvironmentDemo,
		Market:        domain.MarketPerpetualFutures,
		Symbol:        "ETHUSDT",
		Side:          "BUY",
		PositionSide:  "LONG",
		MarginMode:    domain.MarginModeCross,
		PositionMode:  domain.PositionModeHedge,
		OrderType:     "LIMIT",
		TimeInForce:   "GTC",
		QtyDecimal:    "1",
		PriceDecimal:  &price,
		ClientOrderID: "cid-1",
		Credential: adapter.ParsedCredential{Metadata: map[string]string{
			"api_key":    "key",
			"api_secret": "secret",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != "NEW" || result.ExchangeOrderID != "1001" {
		t.Fatalf("unexpected order result: %+v", result)
	}

	stream, err := factory.UserDataStream()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	events := make(chan adapter.UserDataOrderEvent, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- stream.Listen(ctx, adapter.UserDataStreamRequest{
			PortfolioID: 1,
			VenueID:     2,
			Credential: adapter.ParsedCredential{Metadata: map[string]string{
				"api_key":    "key",
				"api_secret": "secret",
			}},
		}, func(_ context.Context, event adapter.UserDataEvent) error {
			if event.Order == nil {
				return nil
			}
			events <- *event.Order
			cancel()
			return nil
		})
	}()
	waitForSubscribers(t, mock, 1)
	mock.EmitFuturesOrderEvent(mockserver.BinanceOrderEvent{
		Symbol:                      "ETHUSDT",
		ClientOrderID:               "cid-1",
		ExchangeOrderID:             "1001",
		ExchangeTradeID:             "9001",
		Side:                        "BUY",
		PositionSide:                "LONG",
		OrderType:                   "LIMIT",
		TimeInForce:                 "GTC",
		ExecutionType:               "TRADE",
		OrderStatus:                 "PARTIALLY_FILLED",
		OrigQtyDecimal:              "1",
		PriceDecimal:                "2000",
		AveragePriceDecimal:         "2000",
		LastFilledQtyDecimal:        "0.2",
		LastFilledPriceDecimal:      "2000",
		LastQuoteQtyDecimal:         "400",
		AccumulatedFilledQtyDecimal: "0.2",
		CumulativeQuoteQtyDecimal:   "400",
		FeeDecimal:                  "0.08",
		FeeAsset:                    "USDT",
		EventTime:                   time.UnixMilli(1700000000000).UTC(),
	})

	select {
	case got := <-events:
		if got.OrderStatus != "PARTIALLY_FILLED" || got.ExchangeTradeID != "9001" {
			t.Fatalf("unexpected stream event: %+v", got)
		}
	case err := <-errs:
		t.Fatalf("stream exited before event: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for partial fill event")
	}
}

func TestBinanceFactoryPortfolioSnapshotReaderUsesMockServer(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()

	route := adapter.Route{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketPerpetualFutures,
	}
	factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{
		RESTBaseURL: server.URL,
		WSBaseURL:   "ws" + strings.TrimPrefix(server.URL, "http"),
	})
	reader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}

	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID:      42,
		PortfolioID: 7,
		VenueID:     3,
		Symbols:     []string{"ETHUSDT"},
		Credential: adapter.ParsedCredential{Metadata: map[string]string{
			"api_key":    "key",
			"api_secret": "secret",
		}},
	})
	if err != nil {
		t.Fatalf("ReadPortfolioSnapshot() error = %v", err)
	}
	if snapshot.WalletBalance != 5000 || snapshot.AvailableBalance != 5000 {
		t.Fatalf("snapshot balances = wallet:%v available:%v, want 5000/5000", snapshot.WalletBalance, snapshot.AvailableBalance)
	}
	if snapshot.OnlineInfo == nil || len(snapshot.OnlineInfo.Futures.RiskMetadata) != 1 {
		t.Fatalf("risk metadata = %+v, want ETHUSDT metadata", snapshot.OnlineInfo)
	}
	meta := snapshot.OnlineInfo.Futures.RiskMetadata[0]
	if meta.Symbol != "ETHUSDT" || meta.ConfiguredLeverage != 1 || meta.TickSize != 0.01 || meta.StepSize != 0.001 {
		t.Fatalf("metadata = %+v, want ETHUSDT leverage/tick/step from mockserver", meta)
	}
}

func TestBinanceSpotFactoryReadsOfficialMockAccountOnly(t *testing.T) {
	mock := mockserver.NewWithConfig(mockserver.Config{SpotAccount: mockserver.SpotAccountFixture{
		CanTrade: true, AccountType: "SPOT", Permissions: []string{"SPOT"},
		Balances: []mockserver.SpotBalanceFixture{
			{Asset: "USDT", Free: "100.01000000", Locked: "0.00000000"},
			{Asset: "BTC", Free: "0.25000000", Locked: "0.01000000"},
		},
	}})
	server := mock.StartHTTP(t)
	defer server.Close()

	route := adapter.Route{
		VenueID: 3, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{RESTBaseURL: server.URL})
	reader, err := factory.PortfolioSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := reader.ReadPortfolioSnapshot(context.Background(), adapter.PortfolioSnapshotRequest{
		UserID: 42, PortfolioID: 7, VenueID: 3,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Credential: adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if mock.Count("GET", "/api/v3/account") != 1 || mock.Count("GET", "/api/v3/portfolio") != 0 {
		t.Fatalf("account=%d retired=%d", mock.Count("GET", "/api/v3/account"), mock.Count("GET", "/api/v3/portfolio"))
	}
	if len(snapshot.Balances) != 2 || snapshot.Balances[1].Asset != "BTC" || snapshot.Balances[1].AvailableDecimal != "0.25000000" {
		t.Fatalf("Spot snapshot = %+v", snapshot.Balances)
	}
}

func TestSpotExchangeInfoFactoryUsesOfficialEndpointAndSharedCache(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()
	route := adapter.Route{
		VenueID: 3, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{RESTBaseURL: server.URL})
	reader, err := factory.SpotSymbolRulesSnapshotReader()
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		snapshot, readErr := reader.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
			VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
			Symbols: []string{"BTCUSDT", "ETHUSDT"},
		})
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(snapshot.RulesBySymbol) != 2 || snapshot.RulesBySymbol["BTCUSDT"].BaseAsset != "BTC" {
			t.Fatalf("snapshot = %#v", snapshot)
		}
	}
	if mock.Count("GET", "/api/v3/exchangeInfo") != 1 || mock.Count("GET", "/fapi/v1/exchangeInfo") != 0 {
		t.Fatalf("Spot exchangeInfo calls api=%d fapi=%d", mock.Count("GET", "/api/v3/exchangeInfo"), mock.Count("GET", "/fapi/v1/exchangeInfo"))
	}
}

func TestFuturesExchangeInfoAndRiskControl(t *testing.T) {
	mock := mockserver.New()
	server := mock.StartHTTP(t)
	defer server.Close()
	route := adapter.Route{
		VenueID: 4, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	factory := NewFactoryWithEndpoints(route, logger.Instance(), Endpoints{RESTBaseURL: server.URL})
	reader, err := factory.SymbolRulesReader()
	if err != nil {
		t.Fatal(err)
	}
	rules, err := reader.ReadSymbolRules(context.Background(), adapter.SymbolRulesRequest{
		VenueID: route.VenueID, Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Symbols: []string{"BTCUSDT"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rules.Symbols) != 1 {
		t.Fatalf("rules = %#v", rules.Symbols)
	}
	rule := rules.Symbols[0]
	if rule.Symbol != "BTCUSDT" || rule.MinQty != 0.001 || rule.StepSize != 0.001 || rule.MinNotional != 5 || rule.TickSize != 0.01 {
		t.Fatalf("Futures rule = %#v", rule)
	}
	if mock.Count("GET", "/fapi/v1/exchangeInfo") != 1 || mock.Count("GET", "/api/v3/exchangeInfo") != 0 {
		t.Fatalf("Futures exchangeInfo calls fapi=%d api=%d", mock.Count("GET", "/fapi/v1/exchangeInfo"), mock.Count("GET", "/api/v3/exchangeInfo"))
	}
}

func waitForSubscribers(t *testing.T, mock *mockserver.Server, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if mock.SubscriberCount() >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("subscriber count = %d, want at least %d", mock.SubscriberCount(), want)
}
