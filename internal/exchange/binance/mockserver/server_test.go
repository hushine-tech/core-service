package mockserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/domain"
)

func TestMockServerFuturesOrderPartialThenTradesComplete(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	mock.EnqueueScenario(BinanceScenario{
		Market:       domain.MarketPerpetualFutures,
		Symbol:       "ETHUSDT",
		Side:         "BUY",
		PositionSide: "LONG",
		OrderType:    "LIMIT",
		TimeInForce:  "GTC",
		OrigQty:      1,
		Price:        2000,
		Events: []BinanceOrderEventStep{
			{Kind: EventAcceptNew},
			{Kind: EventRESTTradesComplete, Fills: []BinanceFill{{TradeID: "9001", Qty: 0.4, Price: 2000, Fee: 0.32, FeeAsset: "USDT"}}},
		},
	})

	form := url.Values{}
	form.Set("symbol", "ETHUSDT")
	form.Set("side", "BUY")
	form.Set("positionSide", "LONG")
	form.Set("type", "LIMIT")
	form.Set("timeInForce", "GTC")
	form.Set("quantity", "1")
	form.Set("price", "2000")
	form.Set("newClientOrderId", "cid-1")
	form.Set("timestamp", "1700000000000")
	form.Set("signature", "sig")
	req, err := http.NewRequest(http.MethodPost, server.URL+"/fapi/v1/order?"+form.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var order map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&order); err != nil {
		t.Fatal(err)
	}
	if order["status"] != "PARTIALLY_FILLED" || order["clientOrderId"] != "cid-1" {
		t.Fatalf("unexpected order response: %+v", order)
	}

	tradeReq, err := http.NewRequest(http.MethodGet, server.URL+"/fapi/v1/userTrades?symbol=ETHUSDT&orderId=1001&timestamp=1700000000001&signature=sig", nil)
	if err != nil {
		t.Fatal(err)
	}
	tradeReq.Header.Set("X-MBX-APIKEY", "key")
	tradeResp, err := server.Client().Do(tradeReq)
	if err != nil {
		t.Fatal(err)
	}
	defer tradeResp.Body.Close()
	var trades []map[string]any
	if err := json.NewDecoder(tradeResp.Body).Decode(&trades); err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 || trades[0]["id"] != float64(9001) {
		t.Fatalf("unexpected trades: %+v", trades)
	}
}

func TestMockServerSpotAccountUsesOfficialEndpointAndExactDecimals(t *testing.T) {
	mock := NewWithConfig(Config{SpotAccount: SpotAccountFixture{
		CanTrade:    true,
		AccountType: "SPOT",
		Permissions: []string{"SPOT"},
		Balances: []SpotBalanceFixture{
			{Asset: "USDT", Free: "100.01000000", Locked: "0.00000000"},
			{Asset: "BTC", Free: "0.25000000", Locked: "0.01000000"},
		},
	}})
	server := mock.StartHTTP(t)
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/api/v3/account?timestamp=1700000000000&signature=sig", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload struct {
		CanTrade bool `json:"canTrade"`
		Balances []struct {
			Asset  string `json:"asset"`
			Free   string `json:"free"`
			Locked string `json:"locked"`
		} `json:"balances"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !payload.CanTrade || len(payload.Balances) != 2 {
		t.Fatalf("status=%d payload=%+v", resp.StatusCode, payload)
	}
	if payload.Balances[1].Asset != "BTC" || payload.Balances[1].Free != "0.25000000" || payload.Balances[1].Locked != "0.01000000" {
		t.Fatalf("BTC balance lost exact shape: %+v", payload.Balances[1])
	}
	if mock.Count(http.MethodGet, "/api/v3/account") != 1 {
		t.Fatalf("account request count = %d, want 1", mock.Count(http.MethodGet, "/api/v3/account"))
	}

	retired, err := server.Client().Get(server.URL + "/api/v3/portfolio")
	if err != nil {
		t.Fatal(err)
	}
	defer retired.Body.Close()
	if retired.StatusCode != http.StatusNotFound {
		t.Fatalf("retired /api/v3/portfolio status = %d, want 404", retired.StatusCode)
	}
}

func TestMockServerResetClearsOrders(t *testing.T) {
	mock := New()
	mock.EnqueueScenario(BinanceScenario{Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT", Side: "BUY", OrderType: "MARKET", OrigQty: 1})
	params := url.Values{"symbol": []string{"ETHUSDT"}, "quantity": []string{"1"}}
	mock.allocateOrder(domain.MarketPerpetualFutures, params, mock.nextScenario())
	if err := mock.Reset(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := mock.OrderCount(); got != 0 {
		t.Fatalf("OrderCount = %d, want 0", got)
	}
}

func TestMockServerIncomeQueueSupportsExactDuplicatesPaginationAndRetryAfter(t *testing.T) {
	mock := New()
	mock.EnqueueIncomePage(BinanceIncomePage{Status: http.StatusTooManyRequests, RetryAfter: "9"})
	mock.EnqueueIncomePage(BinanceIncomePage{Rows: []BinanceIncome{
		{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-0.000000000000000123", Asset: "USDT", Time: time.UnixMilli(1710000000000).UTC(), TranID: "900719925474099312345"},
		{Symbol: "ETHUSDT", IncomeType: "FUNDING_FEE", Income: "0.01", Asset: "USDT", Time: time.UnixMilli(1710000001000).UTC(), TranID: "900719925474099312345"},
	}})
	server := mock.StartHTTP(t)
	defer server.Close()

	request := func(page string) *http.Response {
		t.Helper()
		params := url.Values{"incomeType": {"FUNDING_FEE"}, "startTime": {"1709999999000"}, "endTime": {"1710000002000"}, "page": {page}, "limit": {"1000"}, "timestamp": {"1710000003000"}, "signature": {"sig"}}
		req, err := http.NewRequest(http.MethodGet, server.URL+"/fapi/v1/income?"+params.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-MBX-APIKEY", "key")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	limited := request("1")
	defer limited.Body.Close()
	if limited.StatusCode != http.StatusTooManyRequests || limited.Header.Get("Retry-After") != "9" {
		t.Fatalf("rate-limit response = status %d Retry-After %q", limited.StatusCode, limited.Header.Get("Retry-After"))
	}
	page := request("2")
	defer page.Body.Close()
	var rows []struct {
		Income string      `json:"income"`
		TranID json.Number `json:"tranId"`
	}
	decoder := json.NewDecoder(page.Body)
	decoder.UseNumber()
	if err := decoder.Decode(&rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Income != "-0.000000000000000123" || rows[0].TranID.String() != "900719925474099312345" || rows[1].TranID.String() != rows[0].TranID.String() {
		t.Fatalf("rows = %#v", rows)
	}
	record, ok := mock.LastRequest("/fapi/v1/income")
	if !ok || record.Params.Get("page") != "2" {
		t.Fatalf("last Income request = %#v ok=%t", record, ok)
	}
}

func TestMockServerIncomeQueueSupportsDelayedAndMalformedRows(t *testing.T) {
	mock := New()
	mock.EnqueueIncomePage(BinanceIncomePage{Delay: 20 * time.Millisecond, RawRows: [][]byte{[]byte(`{"income":true}`)}})
	server := mock.StartHTTP(t)
	defer server.Close()
	params := url.Values{"incomeType": {"FUNDING_FEE"}, "startTime": {"1"}, "endTime": {"2"}, "page": {"1"}, "limit": {"1"}, "timestamp": {"3"}, "signature": {"sig"}}
	req, err := http.NewRequest(http.MethodGet, server.URL+"/fapi/v1/income?"+params.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	started := time.Now()
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if time.Since(started) < 15*time.Millisecond {
		t.Fatal("delayed Income page returned before its scenario delay")
	}
	var rows []json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || string(rows[0]) != `{"income":true}` {
		t.Fatalf("malformed row fixture = %s", rows)
	}
}

func TestMockServerScenarioOrchestratesOrderAndFundingIncome(t *testing.T) {
	fundingTime := time.UnixMilli(1710000000000).UTC()
	mock := New()
	mock.EnqueueScenario(BinanceScenario{
		Market:       domain.MarketPerpetualFutures,
		Symbol:       "BTCUSDT",
		Side:         "BUY",
		PositionSide: "BOTH",
		OrderType:    "LIMIT",
		TimeInForce:  "IOC",
		OrigQty:      1,
		Price:        50000,
		Events: []BinanceOrderEventStep{{
			Kind:  EventRESTTradesComplete,
			Fills: []BinanceFill{{TradeID: "7001", Qty: 0.25, Price: 50000, Fee: 5, FeeAsset: "USDT"}},
		}, {Kind: EventOrderExpired}},
		FundingAccountUpdates: []BinanceAccountUpdateStep{{BindOrderPosition: true, Event: BinanceAccountUpdate{
			EventTime: fundingTime, TransactionTime: fundingTime, Reason: "FUNDING_FEE",
			Balances:  []BinanceAccountBalance{{Asset: "USDT", WalletBalance: "999.9875", CrossWalletBalance: "999.9875", BalanceChange: "-0.0125"}},
			Positions: []BinanceAccountPosition{{Symbol: "BTCUSDT", PositionAmount: "999", EntryPrice: "50000", MarginType: "cross", PositionSide: "BOTH"}},
		}}},
		FundingIncomePages: []BinanceIncomePage{{Rows: []BinanceIncome{{
			Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-0.0125", Asset: "USDT", Time: fundingTime, TranID: "8001",
		}}}},
	})
	server := mock.StartHTTP(t)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/ws/scenario-key", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	orderDone := make(chan map[string]any, 1)
	go func() {
		time.Sleep(50 * time.Millisecond)
		params := mockOrderParams("LIMIT", "IOC")
		params.Set("symbol", "BTCUSDT")
		params.Set("positionSide", "BOTH")
		params.Set("price", "50000")
		resp := placeRawMockOrder(t, server.URL, server.Client(), domain.MarketPerpetualFutures, params)
		defer resp.Body.Close()
		var order map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&order); err != nil {
			t.Error(err)
			return
		}
		orderDone <- order
	}()

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	readStarted := time.Now()
	_, accountPayload, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(readStarted); elapsed < 40*time.Millisecond {
		t.Fatalf("Funding account update arrived after %s, before scenario order lifecycle released it", elapsed)
	}
	order := <-orderDone
	if order["status"] != "EXPIRED" || order["executedQty"] != "0.25" {
		t.Fatalf("order = %#v, want IOC partial fill then exchange expiry", order)
	}
	if !strings.Contains(string(accountPayload), `"m":"FUNDING_FEE"`) || !strings.Contains(string(accountPayload), `"pa":"0.25"`) {
		t.Fatalf("account update = %s", accountPayload)
	}

	incomeParams := url.Values{"incomeType": {"FUNDING_FEE"}, "startTime": {"1709999999000"}, "endTime": {"1710000001000"}, "page": {"1"}, "limit": {"1000"}, "timestamp": {"1710000002000"}, "signature": {"sig"}}
	req, err := http.NewRequest(http.MethodGet, server.URL+"/fapi/v1/income?"+incomeParams.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	incomeResp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer incomeResp.Body.Close()
	var rows []map[string]any
	decoder := json.NewDecoder(incomeResp.Body)
	decoder.UseNumber()
	if err := decoder.Decode(&rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0]["income"] != "-0.0125" || rows[0]["tranId"].(json.Number).String() != "8001" {
		t.Fatalf("income rows = %#v", rows)
	}
}

func TestMockServerAccountUpdateQueueSupportsReconnectReplayAndNoPush(t *testing.T) {
	mock := New()
	mock.EnqueueFuturesAccountUpdate(BinanceAccountUpdate{
		EventTime: time.UnixMilli(1710000000456).UTC(), TransactionTime: time.UnixMilli(1710000000400).UTC(), Reason: "FUNDING_FEE",
		Balances: []BinanceAccountBalance{{Asset: "USDT", WalletBalance: "100.00000001", CrossWalletBalance: "99.99999999", BalanceChange: "-0.00000001"}},
	}, true)
	server := mock.StartHTTP(t)
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws/replay-key"
	for attempt := 0; attempt < 2; attempt++ {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, payload, err := conn.ReadMessage()
		_ = conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(payload), `"e":"ACCOUNT_UPDATE"`) || !strings.Contains(string(payload), `"bc":"-0.00000001"`) {
			t.Fatalf("replayed payload = %s", payload)
		}
	}

	empty := New()
	emptyServer := empty.StartHTTP(t)
	defer emptyServer.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(emptyServer.URL, "http")+"/ws/no-push", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("empty Account Update queue unexpectedly pushed a frame")
	}
}

func TestMockServerFuturesExchangeInfoSupportsRiskGateSymbolRules(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	resp, err := server.Client().Get(server.URL + "/fapi/v1/exchangeInfo")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var payload struct {
		Symbols []struct {
			Symbol  string `json:"symbol"`
			Filters []struct {
				FilterType string `json:"filterType"`
				TickSize   string `json:"tickSize"`
				StepSize   string `json:"stepSize"`
				MinQty     string `json:"minQty"`
				Notional   string `json:"notional"`
			} `json:"filters"`
		} `json:"symbols"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	bySymbol := make(map[string]struct {
		Symbol  string `json:"symbol"`
		Filters []struct {
			FilterType string `json:"filterType"`
			TickSize   string `json:"tickSize"`
			StepSize   string `json:"stepSize"`
			MinQty     string `json:"minQty"`
			Notional   string `json:"notional"`
		} `json:"filters"`
	}, len(payload.Symbols))
	for _, symbol := range payload.Symbols {
		bySymbol[symbol.Symbol] = symbol
	}
	if _, ok := bySymbol["ETHUSDT"]; !ok {
		t.Fatalf("unexpected exchangeInfo payload: %+v", payload)
	}
	zec, ok := bySymbol["ZECUSDT"]
	if !ok {
		t.Fatalf("exchangeInfo missing ZECUSDT: %+v", payload)
	}
	hasMinNotional := false
	for _, filter := range zec.Filters {
		if filter.FilterType == "MIN_NOTIONAL" && filter.Notional != "" {
			hasMinNotional = true
		}
	}
	if !hasMinNotional {
		t.Fatalf("exchangeInfo missing MIN_NOTIONAL filter: %+v", zec.Filters)
	}
}

func TestMockServerSpotExchangeInfoUsesOfficialShapeAndRequestedSymbols(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	resp, err := server.Client().Get(server.URL + `/api/v3/exchangeInfo?symbols=%5B%22BTCUSDT%22%5D`)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var payload struct {
		ExchangeFilters []any `json:"exchangeFilters"`
		Symbols         []struct {
			Symbol             string     `json:"symbol"`
			BaseAsset          string     `json:"baseAsset"`
			QuoteAsset         string     `json:"quoteAsset"`
			Status             string     `json:"status"`
			SpotTradingAllowed bool       `json:"isSpotTradingAllowed"`
			Permissions        []string   `json:"permissions"`
			PermissionSets     [][]string `json:"permissionSets"`
			Filters            []struct {
				FilterType string `json:"filterType"`
				StepSize   string `json:"stepSize"`
			} `json:"filters"`
		} `json:"symbols"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Symbols) != 1 {
		t.Fatalf("symbols = %#v, want only requested symbol", payload.Symbols)
	}
	symbol := payload.Symbols[0]
	if symbol.Symbol != "BTCUSDT" || symbol.BaseAsset != "BTC" || symbol.QuoteAsset != "USDT" || symbol.Status != "TRADING" || !symbol.SpotTradingAllowed {
		t.Fatalf("symbol identity = %#v", symbol)
	}
	if len(symbol.Permissions) != 0 || len(symbol.PermissionSets) == 0 || len(symbol.PermissionSets[0]) == 0 || symbol.PermissionSets[0][0] != "SPOT" {
		t.Fatalf("permissions = %#v legacy=%#v", symbol.PermissionSets, symbol.Permissions)
	}
	hasLotSize := false
	for _, filter := range symbol.Filters {
		if filter.FilterType == "LOT_SIZE" && filter.StepSize == "0.00001000" {
			hasLotSize = true
		}
	}
	if !hasLotSize {
		t.Fatalf("LOT_SIZE missing from %#v", symbol.Filters)
	}
	if mock.Count(http.MethodGet, "/api/v3/exchangeInfo") != 1 {
		t.Fatalf("request count = %d, want 1", mock.Count(http.MethodGet, "/api/v3/exchangeInfo"))
	}
}

func TestMockServerSpotExchangeInfoPreservesExactConfigurableFilters(t *testing.T) {
	mock := NewWithConfig(Config{SpotSymbols: []SpotSymbolFixture{{
		Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", BaseAssetPrecision: 8,
		QuoteAsset: "USDT", QuoteAssetPrecision: 8, OrderTypes: []string{"MARKET", "LIMIT"},
		SpotTradingAllowed: true, Permissions: []string{}, PermissionSets: [][]string{{"SPOT", "MARGIN"}},
		Filters: []SpotSymbolFilterFixture{{
			FilterType: "PERCENT_PRICE_BY_SIDE", BidMultiplierUp: "1.20000000", BidMultiplierDown: "0.20000000",
			AskMultiplierUp: "5.00000000", AskMultiplierDown: "0.80000000", AvgPriceMins: 5,
		}, {
			FilterType: "ICEBERG_PARTS", Limit: 10,
		}},
	}}})
	server := mock.StartHTTP(t)
	defer server.Close()

	resp, err := server.Client().Get(server.URL + `/api/v3/exchangeInfo?symbols=%5B%22BTCUSDT%22%5D`)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload struct {
		Symbols []struct {
			Filters []struct {
				FilterType        string `json:"filterType"`
				BidMultiplierUp   string `json:"bidMultiplierUp"`
				AskMultiplierDown string `json:"askMultiplierDown"`
				Limit             int64  `json:"limit"`
			} `json:"filters"`
		} `json:"symbols"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Symbols) != 1 || len(payload.Symbols[0].Filters) != 2 {
		t.Fatalf("payload = %#v", payload)
	}
	percent := payload.Symbols[0].Filters[0]
	iceberg := payload.Symbols[0].Filters[1]
	if percent.BidMultiplierUp != "1.20000000" || percent.AskMultiplierDown != "0.80000000" || iceberg.Limit != 10 {
		t.Fatalf("filters = %#v", payload.Symbols[0].Filters)
	}
}

func TestMockServerFuturesLeveragePreflightEndpoints(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	getResp, current := getMockFuturesSymbolConfig(t, server.URL, server.Client())
	defer getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET symbolConfig status = %d, want 200; payload=%+v", getResp.StatusCode, current)
	}
	if len(current) != 1 || current[0]["symbol"] != "ETHUSDT" || current[0]["leverage"] != float64(1) {
		t.Fatalf("initial symbolConfig = %+v, want ETHUSDT 1x", current)
	}

	setResp, updated := setMockFuturesLeverage(t, server.URL, server.Client(), 3)
	defer setResp.Body.Close()
	if setResp.StatusCode != http.StatusOK {
		t.Fatalf("POST leverage status = %d, want 200; payload=%+v", setResp.StatusCode, updated)
	}
	if updated["symbol"] != "ETHUSDT" || updated["leverage"] != float64(3) {
		t.Fatalf("updated leverage = %+v, want ETHUSDT 3x", updated)
	}

	getResp, current = getMockFuturesSymbolConfig(t, server.URL, server.Client())
	defer getResp.Body.Close()
	if len(current) != 1 || current[0]["leverage"] != float64(3) {
		t.Fatalf("symbolConfig after update = %+v, want 3x", current)
	}
}

func TestMockServerFuturesModeEndpointsDefaultAndIndependentConfiguration(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	if position := getMockFuturesPositionMode(t, server.URL, server.Client()); position {
		t.Fatal("default dualSidePosition = true, want false")
	}
	_, defaults := getMockFuturesSymbolConfigForSymbol(t, server.URL, server.Client(), "ETHUSDT")
	if len(defaults) != 1 || defaults[0]["marginType"] != "cross" {
		t.Fatalf("default symbolConfig = %#v, want ETHUSDT cross", defaults)
	}

	if err := mock.SetFuturesPositionMode("hedge"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []struct {
		symbol string
		mode   string
	}{
		{symbol: "BTCUSDT", mode: "isolated"},
		{symbol: "ETHUSDT", mode: "cross"},
		{symbol: "ZECUSDT", mode: "isolated"},
	} {
		if err := mock.SetFuturesSymbolMarginMode(mode.symbol, mode.mode); err != nil {
			t.Fatal(err)
		}
	}
	position := getMockFuturesPositionMode(t, server.URL, server.Client())
	if position != true {
		t.Fatalf("dualSidePosition = %t, want true", position)
	}
	for _, want := range []struct {
		symbol string
		mode   string
	}{
		{symbol: "BTCUSDT", mode: "isolated"},
		{symbol: "ETHUSDT", mode: "cross"},
		{symbol: "ZECUSDT", mode: "isolated"},
	} {
		_, got := getMockFuturesSymbolConfigForSymbol(t, server.URL, server.Client(), want.symbol)
		if len(got) != 1 || got[0]["marginType"] != want.mode {
			t.Fatalf("symbolConfig(%s) = %#v, want %s", want.symbol, got, want.mode)
		}
	}
}

func TestMockServerFuturesModeRequestLogDistinguishesReadsFromLeverageMutation(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	for _, rawURL := range []string{
		server.URL + "/fapi/v1/positionSide/dual?timestamp=1&signature=sig",
		server.URL + "/fapi/v1/symbolConfig?symbol=BTCUSDT&timestamp=2&signature=sig",
		server.URL + "/fapi/v1/symbolConfig?symbol=ETHUSDT&timestamp=3&signature=sig",
	} {
		req, err := http.NewRequest(http.MethodGet, rawURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-MBX-APIKEY", "test-key")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d", req.URL.Path, resp.StatusCode)
		}
	}

	got := mock.RequestLog()
	want := []RequestRecord{
		{Method: http.MethodGet, Path: "/fapi/v1/positionSide/dual"},
		{Method: http.MethodGet, Path: "/fapi/v1/symbolConfig"},
		{Method: http.MethodGet, Path: "/fapi/v1/symbolConfig"},
	}
	if len(got) != len(want) {
		t.Fatalf("request log = %#v, want %d reads", got, len(want))
	}
	for index := range want {
		if got[index].Method != want[index].Method || got[index].Path != want[index].Path {
			t.Fatalf("request log[%d] = %#v, want %#v", index, got[index], want[index])
		}
	}
	if got := mock.Count(http.MethodPost, "/fapi/v1/leverage"); got != 0 {
		t.Fatalf("leverage POST count = %d, want 0 after mode reads", got)
	}
}

func TestMockServerSceneAPISetGetAndReset(t *testing.T) {
	mock := New()
	server := mock.StartHTTP(t)
	defer server.Close()

	resp, err := server.Client().Post(server.URL+"/mock/scene?scene=2", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /mock/scene status = %d, want 202", resp.StatusCode)
	}

	sceneResp, err := server.Client().Get(server.URL + "/mock/scene")
	if err != nil {
		t.Fatal(err)
	}
	defer sceneResp.Body.Close()
	var scene map[string]any
	if err := json.NewDecoder(sceneResp.Body).Decode(&scene); err != nil {
		t.Fatal(err)
	}
	if scene["scene"] != float64(2) {
		t.Fatalf("scene = %+v, want 2", scene)
	}

	resetResp, err := server.Client().Post(server.URL+"/mock/reset", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resetResp.Body.Close()

	sceneResp, err = server.Client().Get(server.URL + "/mock/scene")
	if err != nil {
		t.Fatal(err)
	}
	defer sceneResp.Body.Close()
	scene = map[string]any{}
	if err := json.NewDecoder(sceneResp.Body).Decode(&scene); err != nil {
		t.Fatal(err)
	}
	if scene["scene"] != float64(1) {
		t.Fatalf("scene after reset = %+v, want 1", scene)
	}
}

func TestMockServerSceneMatrixFuturesOrders(t *testing.T) {
	tests := []struct {
		name       string
		scene      int
		orderType  string
		tif        string
		wantStatus string
		wantExec   string
		wantHTTP   int
	}{
		{name: "scene1_market_filled", scene: 1, orderType: "MARKET", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_fok_filled", scene: 1, orderType: "LIMIT", tif: "FOK", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_ioc_filled", scene: 1, orderType: "LIMIT", tif: "IOC", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_gtc_filled", scene: 1, orderType: "LIMIT", tif: "GTC", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_gtd_filled", scene: 1, orderType: "LIMIT", tif: "GTD", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_gtx_posts", scene: 1, orderType: "LIMIT", tif: "GTX", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene2_gtc_partial_open", scene: 2, orderType: "LIMIT", tif: "GTC", wantStatus: "PARTIALLY_FILLED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_gtd_partial_open", scene: 2, orderType: "LIMIT", tif: "GTD", wantStatus: "PARTIALLY_FILLED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_fok_expires_without_fill", scene: 2, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene2_ioc_partial_expires", scene: 2, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_market_partial_expires", scene: 2, orderType: "MARKET", wantStatus: "EXPIRED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_gtx_posts", scene: 2, orderType: "LIMIT", tif: "GTX", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene3_gtc_partial_then_scheduled", scene: 3, orderType: "LIMIT", tif: "GTC", wantStatus: "PARTIALLY_FILLED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene3_gtd_partial_then_scheduled", scene: 3, orderType: "LIMIT", tif: "GTD", wantStatus: "PARTIALLY_FILLED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene3_fok_expires_without_fill", scene: 3, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene3_ioc_partial_expires", scene: 3, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene4_gtc_resting", scene: 4, orderType: "LIMIT", tif: "GTC", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_gtd_resting", scene: 4, orderType: "LIMIT", tif: "GTD", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_fok_expires", scene: 4, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_ioc_expires", scene: 4, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_gtx_rests", scene: 4, orderType: "LIMIT", tif: "GTX", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_market_expires", scene: 4, orderType: "MARKET", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene5_post_only_expires", scene: 5, orderType: "LIMIT", tif: "GTX", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene5_non_post_only_fills", scene: 5, orderType: "LIMIT", tif: "GTC", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene6_gtc_no_liquidity_rests", scene: 6, orderType: "LIMIT", tif: "GTC", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_gtd_no_liquidity_rests", scene: 6, orderType: "LIMIT", tif: "GTD", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_fok_no_liquidity_expires", scene: 6, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_ioc_no_liquidity_expires", scene: 6, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_gtx_no_liquidity_rests", scene: 6, orderType: "LIMIT", tif: "GTX", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_market_no_liquidity_expires", scene: 6, orderType: "MARKET", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene7_rejected", scene: 7, orderType: "LIMIT", tif: "GTC", wantHTTP: http.StatusBadRequest},
		{name: "scene8_rate_limited", scene: 8, orderType: "LIMIT", tif: "GTC", wantHTTP: http.StatusTooManyRequests},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := NewWithConfig(Config{Scene3Delay: time.Hour})
			server := mock.StartHTTP(t)
			defer server.Close()
			setMockScene(t, server.URL, tt.scene)

			resp, order := placeMockFuturesOrder(t, server.URL, server.Client(), tt.orderType, tt.tif)
			defer resp.Body.Close()
			if resp.StatusCode != tt.wantHTTP {
				t.Fatalf("HTTP status = %d, want %d; order=%+v", resp.StatusCode, tt.wantHTTP, order)
			}
			if tt.wantHTTP != http.StatusOK {
				return
			}
			if order["status"] != tt.wantStatus {
				t.Fatalf("status = %v, want %s; order=%+v", order["status"], tt.wantStatus, order)
			}
			if order["executedQty"] != tt.wantExec {
				t.Fatalf("executedQty = %v, want %s; order=%+v", order["executedQty"], tt.wantExec, order)
			}
		})
	}
}

func TestMockServerSceneMatrixSpotOrders(t *testing.T) {
	tests := []struct {
		name       string
		scene      int
		orderType  string
		tif        string
		wantStatus string
		wantExec   string
		wantHTTP   int
	}{
		{name: "scene1_market_filled", scene: 1, orderType: "MARKET", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_gtc_filled", scene: 1, orderType: "LIMIT", tif: "GTC", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_ioc_filled", scene: 1, orderType: "LIMIT", tif: "IOC", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_fok_filled", scene: 1, orderType: "LIMIT", tif: "FOK", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene1_limit_maker_posts", scene: 1, orderType: "LIMIT_MAKER", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene2_market_partial_expires", scene: 2, orderType: "MARKET", wantStatus: "EXPIRED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_gtc_partial_open", scene: 2, orderType: "LIMIT", tif: "GTC", wantStatus: "PARTIALLY_FILLED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_ioc_partial_expires", scene: 2, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene2_fok_expires_without_fill", scene: 2, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene2_limit_maker_posts", scene: 2, orderType: "LIMIT_MAKER", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene3_gtc_partial_then_scheduled", scene: 3, orderType: "LIMIT", tif: "GTC", wantStatus: "PARTIALLY_FILLED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene3_ioc_partial_expires", scene: 3, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0.2", wantHTTP: http.StatusOK},
		{name: "scene3_fok_expires_without_fill", scene: 3, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_market_expires", scene: 4, orderType: "MARKET", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_gtc_rests", scene: 4, orderType: "LIMIT", tif: "GTC", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_ioc_expires", scene: 4, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_fok_expires", scene: 4, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene4_limit_maker_rests", scene: 4, orderType: "LIMIT_MAKER", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene5_limit_maker_expires", scene: 5, orderType: "LIMIT_MAKER", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene5_non_post_only_fills", scene: 5, orderType: "LIMIT", tif: "GTC", wantStatus: "FILLED", wantExec: "1", wantHTTP: http.StatusOK},
		{name: "scene6_market_no_liquidity_expires", scene: 6, orderType: "MARKET", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_gtc_no_liquidity_rests", scene: 6, orderType: "LIMIT", tif: "GTC", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_ioc_no_liquidity_expires", scene: 6, orderType: "LIMIT", tif: "IOC", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_fok_no_liquidity_expires", scene: 6, orderType: "LIMIT", tif: "FOK", wantStatus: "EXPIRED", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene6_limit_maker_no_liquidity_rests", scene: 6, orderType: "LIMIT_MAKER", wantStatus: "NEW", wantExec: "0", wantHTTP: http.StatusOK},
		{name: "scene7_rejected", scene: 7, orderType: "LIMIT", tif: "GTC", wantHTTP: http.StatusBadRequest},
		{name: "scene8_rate_limited", scene: 8, orderType: "LIMIT", tif: "GTC", wantHTTP: http.StatusTooManyRequests},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := NewWithConfig(Config{Scene3Delay: time.Hour})
			server := mock.StartHTTP(t)
			defer server.Close()
			setMockScene(t, server.URL, tt.scene)

			resp, order := placeMockSpotOrder(t, server.URL, server.Client(), tt.orderType, tt.tif)
			defer resp.Body.Close()
			if resp.StatusCode != tt.wantHTTP {
				t.Fatalf("HTTP status = %d, want %d; order=%+v", resp.StatusCode, tt.wantHTTP, order)
			}
			if tt.wantHTTP != http.StatusOK {
				return
			}
			if order["status"] != tt.wantStatus {
				t.Fatalf("status = %v, want %s; order=%+v", order["status"], tt.wantStatus, order)
			}
			if order["executedQty"] != tt.wantExec {
				t.Fatalf("executedQty = %v, want %s; order=%+v", order["executedQty"], tt.wantExec, order)
			}
		})
	}
}

func TestMockServerRejectsMarketSpecificOrderContracts(t *testing.T) {
	tests := []struct {
		name   string
		market domain.Market
		params url.Values
	}{
		{
			name:   "spot rejects futures GTD",
			market: domain.MarketSpot,
			params: mockLimitOrderParams("GTD"),
		},
		{
			name:   "spot rejects futures GTX",
			market: domain.MarketSpot,
			params: mockLimitOrderParams("GTX"),
		},
		{
			name:   "spot LIMIT_MAKER rejects time in force",
			market: domain.MarketSpot,
			params: mockOrderParams("LIMIT_MAKER", "GTC"),
		},
		{
			name:   "futures rejects spot LIMIT_MAKER",
			market: domain.MarketPerpetualFutures,
			params: mockOrderParams("LIMIT_MAKER", ""),
		},
		{
			name:   "futures GTD requires good till date",
			market: domain.MarketPerpetualFutures,
			params: mockLimitOrderParams("GTD"),
		},
		{
			name:   "spot MARKET rejects time in force",
			market: domain.MarketSpot,
			params: mockOrderParams("MARKET", "GTC"),
		},
		{
			name:   "futures MARKET rejects time in force",
			market: domain.MarketPerpetualFutures,
			params: mockOrderParams("MARKET", "IOC"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := New()
			server := mock.StartHTTP(t)
			defer server.Close()

			resp := placeRawMockOrder(t, server.URL, server.Client(), tt.market, tt.params)
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("HTTP status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
			}
			if mock.OrderCount() != 0 {
				t.Fatalf("order count = %d, want 0 after rejected contract", mock.OrderCount())
			}
		})
	}
}

func TestMockServerScene3EmitsDelayedWebsocketFinalFill(t *testing.T) {
	mock := NewWithConfig(Config{Scene3Delay: 10 * time.Millisecond})
	server := mock.StartHTTP(t)
	defer server.Close()
	setMockScene(t, server.URL, 3)

	listenReq, err := http.NewRequest(http.MethodPost, server.URL+"/fapi/v1/listenKey", nil)
	if err != nil {
		t.Fatal(err)
	}
	listenReq.Header.Set("X-MBX-APIKEY", "key")
	listenResp, err := server.Client().Do(listenReq)
	if err != nil {
		t.Fatal(err)
	}
	defer listenResp.Body.Close()
	var listenPayload map[string]string
	if err := json.NewDecoder(listenResp.Body).Decode(&listenPayload); err != nil {
		t.Fatal(err)
	}
	wsURL := "ws" + server.URL[len("http"):] + "/ws/" + listenPayload["listenKey"]
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	resp, order := placeMockFuturesOrder(t, server.URL, server.Client(), "LIMIT", "GTC")
	defer resp.Body.Close()
	if order["status"] != "PARTIALLY_FILLED" {
		t.Fatalf("initial order = %+v, want PARTIALLY_FILLED", order)
	}

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	_, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	var event map[string]any
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatal(err)
	}
	orderEvent := event["o"].(map[string]any)
	if orderEvent["X"] != "FILLED" || orderEvent["l"] != "0.8" || orderEvent["z"] != "1" {
		t.Fatalf("unexpected ws final fill: %s", string(payload))
	}
}

func TestMockServerScene9DelaysLongEnoughForClientTimeout(t *testing.T) {
	for _, market := range []domain.Market{domain.MarketSpot, domain.MarketPerpetualFutures} {
		t.Run(market.String(), func(t *testing.T) {
			mock := NewWithConfig(Config{Scene9Delay: 50 * time.Millisecond})
			server := mock.StartHTTP(t)
			defer server.Close()
			setMockScene(t, server.URL, 9)

			client := &http.Client{Timeout: 5 * time.Millisecond}
			var resp *http.Response
			if market == domain.MarketSpot {
				resp, _ = placeMockSpotOrder(t, server.URL, client, "LIMIT", "GTC")
			} else {
				resp, _ = placeMockFuturesOrder(t, server.URL, client, "LIMIT", "GTC")
			}
			if resp != nil {
				_ = resp.Body.Close()
				t.Fatalf("scene 9 response status = %d, want client timeout", resp.StatusCode)
			}
		})
	}
}

func setMockScene(t *testing.T, baseURL string, scene int) {
	t.Helper()
	resp, err := http.Post(baseURL+"/mock/scene?scene="+formatIntForTest(scene), "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("set scene status = %d, want 202", resp.StatusCode)
	}
}

func placeMockFuturesOrder(t *testing.T, baseURL string, client *http.Client, orderType, tif string) (*http.Response, map[string]any) {
	t.Helper()
	form := mockOrderParams(orderType, tif)
	form.Set("positionSide", "LONG")
	if tif == "GTD" {
		form.Set("goodTillDate", strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10))
	}
	return placeMockOrder(t, baseURL, client, "/fapi/v1/order", form)
}

func placeMockSpotOrder(t *testing.T, baseURL string, client *http.Client, orderType, tif string) (*http.Response, map[string]any) {
	t.Helper()
	return placeMockOrder(t, baseURL, client, "/api/v3/order", mockOrderParams(orderType, tif))
}

func placeMockOrder(t *testing.T, baseURL string, client *http.Client, path string, form url.Values) (*http.Response, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+path+"?"+form.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		var netErr interface{ Timeout() bool }
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, nil
		}
		t.Fatal(err)
	}
	var order map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&order); err != nil {
		t.Fatal(err)
	}
	return resp, order
}

func mockLimitOrderParams(tif string) url.Values {
	return mockOrderParams("LIMIT", tif)
}

func mockOrderParams(orderType, tif string) url.Values {
	form := url.Values{}
	form.Set("symbol", "ETHUSDT")
	form.Set("side", "BUY")
	form.Set("type", orderType)
	if tif != "" {
		form.Set("timeInForce", tif)
	}
	form.Set("quantity", "1")
	if orderType != "MARKET" {
		form.Set("price", "2000")
	}
	form.Set("newClientOrderId", "cid-"+formatIntForTest(time.Now().Nanosecond()))
	form.Set("timestamp", "1700000000000")
	form.Set("signature", "sig")
	return form
}

func placeRawMockOrder(t *testing.T, baseURL string, client *http.Client, market domain.Market, params url.Values) *http.Response {
	t.Helper()
	path := "/api/v3/order"
	if market == domain.MarketPerpetualFutures {
		path = "/fapi/v1/order"
		params.Set("positionSide", "LONG")
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+path+"?"+params.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func getMockFuturesSymbolConfig(t *testing.T, baseURL string, client *http.Client) (*http.Response, []map[string]any) {
	return getMockFuturesSymbolConfigForSymbol(t, baseURL, client, "ETHUSDT")
}

func getMockFuturesSymbolConfigForSymbol(t *testing.T, baseURL string, client *http.Client, symbol string) (*http.Response, []map[string]any) {
	t.Helper()
	form := url.Values{}
	form.Set("symbol", symbol)
	form.Set("timestamp", "1700000000000")
	form.Set("signature", "sig")
	req, err := http.NewRequest(http.MethodGet, baseURL+"/fapi/v1/symbolConfig?"+form.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var payload []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	return resp, payload
}

func getMockFuturesPositionMode(t *testing.T, baseURL string, client *http.Client) bool {
	t.Helper()
	form := url.Values{}
	form.Set("timestamp", "1700000000000")
	form.Set("signature", "sig")
	req, err := http.NewRequest(http.MethodGet, baseURL+"/fapi/v1/positionSide/dual?"+form.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload struct {
		DualSidePosition bool `json:"dualSidePosition"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET positionSide status = %d", resp.StatusCode)
	}
	return payload.DualSidePosition
}

func setMockFuturesLeverage(t *testing.T, baseURL string, client *http.Client, leverage int) (*http.Response, map[string]any) {
	t.Helper()
	form := url.Values{}
	form.Set("symbol", "ETHUSDT")
	form.Set("leverage", formatIntForTest(leverage))
	form.Set("timestamp", "1700000000000")
	form.Set("signature", "sig")
	req, err := http.NewRequest(http.MethodPost, baseURL+"/fapi/v1/leverage?"+form.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-MBX-APIKEY", "key")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	return resp, payload
}

func formatIntForTest(value int) string {
	return strconv.Itoa(value)
}
