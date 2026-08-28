package binance

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestParseFuturesAccountUpdatePreservesExactFundingFacts(t *testing.T) {
	raw := []byte(`{
		"e":"ACCOUNT_UPDATE","E":1710000000456,"T":1710000000400,
		"a":{"m":"FUNDING_FEE","B":[
			{"a":"USDT","wb":"9007199254740993.00000001","cw":"9007199254740992.99999999","bc":"-0.00000001"}
		],"P":[
			{"s":"BTCUSDT","pa":"2.00000000","ep":"100.00000000","bep":"99.99999999","cr":"0.123456789012345678","up":"-0.00000001","mt":"isolated","iw":"50.00000001","ps":"LONG"}
		]}}
	`)
	event, known, err := NewUserDataStreamParser(domain.MarketPerpetualFutures).ParseEvent(raw)
	if err != nil {
		t.Fatalf("ParseEvent: %v", err)
	}
	if !known || event.Kind != adapter.UserDataEventAccountUpdate || event.Account == nil || event.Order != nil {
		t.Fatalf("event = %#v, want one canonical account update", event)
	}
	if !event.EventTime.Equal(time.UnixMilli(1710000000456).UTC()) || !event.TransactionTime.Equal(time.UnixMilli(1710000000400).UTC()) {
		t.Fatalf("event times = (%s, %s)", event.EventTime, event.TransactionTime)
	}
	account := event.Account
	if account.Reason != "funding_fee" || len(account.Balances) != 1 || len(account.Positions) != 1 {
		t.Fatalf("account = %#v", account)
	}
	balance := account.Balances[0]
	if balance.Asset != "USDT" || balance.WalletBalanceDecimal != "9007199254740993.00000001" ||
		balance.CrossWalletBalanceDecimal != "9007199254740992.99999999" || balance.BalanceChangeDecimal != "-0.00000001" {
		t.Fatalf("balance = %#v", balance)
	}
	position := account.Positions[0]
	if position.Symbol != "BTCUSDT" || position.PositionSide != "LONG" || position.MarginMode != "isolated" ||
		position.SignedQtyDecimal != "2.00000000" || position.EntryPriceDecimal != "100.00000000" ||
		position.BreakEvenPriceDecimal != "99.99999999" || position.AccumulatedRealizedPnlDecimal != "0.123456789012345678" ||
		position.UnrealizedPnlDecimal != "-0.00000001" || position.IsolatedWalletDecimal != "50.00000001" {
		t.Fatalf("position = %#v", position)
	}
	if !json.Valid(account.RawPayload) || !strings.Contains(string(account.RawPayload), `"bc":"-0.00000001"`) {
		t.Fatalf("raw payload = %s", account.RawPayload)
	}
}

func TestUserDataStreamParserReturnsCanonicalOrderAndIgnoresUnknown(t *testing.T) {
	orderPayload := []byte(`{"e":"ORDER_TRADE_UPDATE","E":1710000000456,"o":{"s":"ETHUSDT","c":"cid","S":"BUY","ps":"BOTH","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","i":3,"t":4,"q":"0.2","p":"0","ap":"3100","l":"0.2","L":"3100","z":"0.2","n":"0.04","N":"USDT"}}`)
	event, known, err := NewUserDataStreamParser(domain.MarketPerpetualFutures).ParseEvent(orderPayload)
	if err != nil {
		t.Fatalf("ParseEvent(order): %v", err)
	}
	if !known || event.Kind != adapter.UserDataEventOrderUpdate || event.Order == nil || event.Account != nil || event.Order.ExchangeOrderID != "3" || event.Order.ExchangeTradeID != "4" {
		t.Fatalf("event = %#v", event)
	}

	unknown, known, err := NewUserDataStreamParser(domain.MarketPerpetualFutures).ParseEvent([]byte(`{"e":"MARGIN_CALL","E":1710000000457}`))
	if err != nil || known || unknown.Kind != "" {
		t.Fatalf("unknown event = %#v known=%t err=%v, want ignored", unknown, known, err)
	}
}

func TestUserDataStreamParserKeepsSpotOrdersAndRejectsFundingOnSpot(t *testing.T) {
	spotPayload := []byte(`{"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot","S":"BUY","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","i":1,"t":2,"q":"0.1","l":"0.1","L":"3000","Y":"300","z":"0.1","Z":"300","n":"0.03","N":"USDT"}`)
	event, known, err := NewUserDataStreamParser(domain.MarketSpot).ParseEvent(spotPayload)
	if err != nil || !known || event.Kind != adapter.UserDataEventOrderUpdate || event.Order == nil || event.Order.ExchangeTradeID != "2" {
		t.Fatalf("spot event = %#v known=%t err=%v", event, known, err)
	}
	if _, _, err := NewUserDataStreamParser(domain.MarketSpot).ParseEvent([]byte(`{"e":"ACCOUNT_UPDATE","E":1710000000456,"T":1710000000400,"a":{"m":"FUNDING_FEE","B":[],"P":[]}}`)); err == nil {
		t.Fatal("Spot parser accepted Futures Funding account event")
	}
}

func TestParseSpotUserDataOrderEventTrade(t *testing.T) {
	event, err := ParseSpotUserDataOrderEvent([]byte(`{
		"e": "executionReport",
		"E": 1710000000123,
		"s": "ETHUSDT",
		"c": "spot-client-1",
		"S": "BUY",
		"o": "LIMIT",
		"f": "GTC",
		"x": "TRADE",
		"X": "PARTIALLY_FILLED",
		"i": 987654321,
		"t": 12345,
		"q": "1",
		"l": "0.1",
		"L": "3000",
		"Y": "300",
		"z": "0.3",
		"Z": "900",
		"n": "0.03",
		"N": "USDT"
	}`))
	if err != nil {
		t.Fatalf("ParseSpotUserDataOrderEvent: %v", err)
	}

	if event.EventSource != "websocket" ||
		event.Symbol != "ETHUSDT" ||
		event.ClientOrderID != "spot-client-1" ||
		event.ExchangeOrderID != "987654321" ||
		event.ExchangeTradeID != "12345" ||
		event.Side != "BUY" ||
		event.PositionSide != "" ||
		event.OrderType != "LIMIT" ||
		event.TimeInForce != "GTC" ||
		event.ExecutionType != "TRADE" ||
		event.OrderStatus != "PARTIALLY_FILLED" ||
		event.LastFilledQtyDecimal != "0.1" ||
		event.LastFilledPriceDecimal != "3000" ||
		event.AccumulatedFilledQtyDecimal != "0.3" ||
		event.FeeDecimal != "0.03" ||
		event.FeeAsset != "USDT" ||
		event.ReduceOnly {
		t.Fatalf("event = %+v", event)
	}
	wantTime := time.UnixMilli(1710000000123).UTC()
	if !event.EventTime.Equal(wantTime) {
		t.Fatalf("event time = %s, want %s", event.EventTime, wantTime)
	}
}

func TestParseSpotUserDataOrderEventPreservesTradeIDZero(t *testing.T) {
	event, err := ParseSpotUserDataOrderEvent([]byte(`{
		"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot-trade-zero",
		"S":"BUY","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED",
		"i":987654321,"t":0,"q":"0.1","l":"0.1","L":"3000","Y":"300",
		"z":"0.1","Z":"300","n":"0.03","N":"USDT"
	}`))
	if err != nil {
		t.Fatalf("ParseSpotUserDataOrderEvent: %v", err)
	}
	if event.ExchangeTradeID != "0" {
		t.Fatalf("exchange trade ID = %q, want Binance's valid first trade ID 0", event.ExchangeTradeID)
	}
}

func TestParseUserDataOrderEventRejectsMissingOrderOrTradeID(t *testing.T) {
	tests := []struct {
		name  string
		parse func([]byte) (UserDataOrderEvent, error)
		body  string
	}{
		{
			name:  "Spot missing order ID",
			parse: ParseSpotUserDataOrderEvent,
			body:  `{"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot-missing-order","S":"BUY","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","t":0,"q":"0.1","l":"0.1","L":"3000","Y":"300","z":"0.1","Z":"300","n":"0","N":null}`,
		},
		{
			name:  "Spot missing trade ID",
			parse: ParseSpotUserDataOrderEvent,
			body:  `{"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot-missing-trade","S":"BUY","o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","i":1,"q":"0.1","l":"0.1","L":"3000","Y":"300","z":"0.1","Z":"300","n":"0","N":null}`,
		},
		{
			name:  "Futures missing order ID",
			parse: ParseFuturesUserDataOrderEvent,
			body:  `{"e":"ORDER_TRADE_UPDATE","E":1710000000456,"o":{"s":"ETHUSDT","c":"autoclose-missing-order","S":"SELL","ps":"BOTH","o":"MARKET","f":"GTC","x":"CALCULATED","X":"FILLED","t":0,"q":"0.2","p":"0","ap":"3100","l":"0.2","L":"3100","z":"0.2","n":"0","N":null}}`,
		},
		{
			name:  "Futures missing trade ID",
			parse: ParseFuturesUserDataOrderEvent,
			body:  `{"e":"ORDER_TRADE_UPDATE","E":1710000000456,"o":{"s":"ETHUSDT","c":"autoclose-missing-trade","S":"SELL","ps":"BOTH","o":"MARKET","f":"GTC","x":"CALCULATED","X":"FILLED","i":1,"q":"0.2","p":"0","ap":"3100","l":"0.2","L":"3100","z":"0.2","n":"0","N":null}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if event, err := tt.parse([]byte(tt.body)); err == nil {
				t.Fatalf("event = %+v, want missing raw ID rejection", event)
			}
		})
	}
}

func TestParseFuturesUserDataOrderEventPreservesTradeIDZero(t *testing.T) {
	event, err := ParseFuturesUserDataOrderEvent([]byte(`{
		"e":"ORDER_TRADE_UPDATE","E":1710000000456,"o":{
			"s":"ETHUSDT","c":"autoclose-trade-zero","S":"SELL","ps":"BOTH",
			"o":"MARKET","f":"GTC","x":"CALCULATED","X":"FILLED","i":1,"t":0,
			"q":"0.2","p":"0","ap":"3100","l":"0.2","L":"3100","z":"0.2","n":"0","N":null
		}
	}`))
	if err != nil {
		t.Fatalf("ParseFuturesUserDataOrderEvent: %v", err)
	}
	if event.ExchangeTradeID != "0" {
		t.Fatalf("exchange trade ID = %q, want Binance's valid first trade ID 0", event.ExchangeTradeID)
	}
}

func TestParseSpotUserDataOrderEventPreservesExactExecutionFacts(t *testing.T) {
	event, err := ParseSpotUserDataOrderEvent([]byte(`{
		"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot-exact-ws",
		"S":"BUY","o":"LIMIT","f":"GTC","x":"TRADE","X":"PARTIALLY_FILLED",
		"i":987654322,"t":12346,
		"q":"9007199254740994.00000000","l":"9007199254740993.00000000",
		"L":"0.00000001","Y":"90071992.547409930000000000",
		"z":"9007199254740993.00000000","Z":"90071992.547409930000000000",
		"n":"0.00000001","N":"BNB"
	}`))
	if err != nil {
		t.Fatalf("ParseSpotUserDataOrderEvent: %v", err)
	}
	if event.OrigQtyDecimal != "9007199254740994.00000000" ||
		event.LastFilledQtyDecimal != "9007199254740993.00000000" ||
		event.LastFilledPriceDecimal != "0.00000001" ||
		event.LastQuoteQtyDecimal != "90071992.547409930000000000" ||
		event.AccumulatedFilledQtyDecimal != "9007199254740993.00000000" ||
		event.CumulativeQuoteQtyDecimal != "90071992.547409930000000000" ||
		event.RemainingQtyDecimal != "1" || event.FeeDecimal != "0.00000001" || event.FeeAsset != "BNB" {
		t.Fatalf("exact event = %#v", event)
	}
	mapped := toAdapterUserDataOrderEvent(event)
	if mapped.OrigQtyDecimal != event.OrigQtyDecimal ||
		mapped.LastQuoteQtyDecimal != event.LastQuoteQtyDecimal ||
		mapped.CumulativeQuoteQtyDecimal != event.CumulativeQuoteQtyDecimal ||
		mapped.FeeDecimal != event.FeeDecimal {
		t.Fatalf("mapped event = %#v", mapped)
	}
}

func TestParseSpotUserDataOrderEventPreservesIndependentRawQuoteFacts(t *testing.T) {
	event, err := ParseSpotUserDataOrderEvent([]byte(`{
		"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot-rounded-ws",
		"S":"BUY","o":"LIMIT","f":"GTC","x":"TRADE","X":"FILLED",
		"i":987654323,"t":12347,"q":"0.2","l":"0.2","L":"2500.00",
		"Y":"499.99","z":"0.2","Z":"499.98","n":"0.01","N":"USDT"
	}`))
	if err != nil {
		t.Fatalf("ParseSpotUserDataOrderEvent: %v", err)
	}
	if event.LastQuoteQtyDecimal != "499.99" || event.CumulativeQuoteQtyDecimal != "499.98" {
		t.Fatalf("raw quote facts = (%q, %q), want (499.99, 499.98)", event.LastQuoteQtyDecimal, event.CumulativeQuoteQtyDecimal)
	}
}

func TestParseSpotUserDataOrderEventRejectsNonzeroFeeWithoutAsset(t *testing.T) {
	_, err := ParseSpotUserDataOrderEvent([]byte(`{
		"e":"executionReport","E":1710000000123,"s":"ETHUSDT","c":"spot-missing-fee-asset",
		"S":"BUY","o":"LIMIT","f":"GTC","x":"TRADE","X":"FILLED",
		"i":987654324,"t":12348,"q":"0.2","l":"0.2","L":"2500.00",
		"Y":"500.00","z":"0.2","Z":"500.00","n":"0.01"
	}`))
	if err == nil || !strings.Contains(err.Error(), "fee asset") {
		t.Fatalf("error = %v, want missing fee asset rejection", err)
	}
}

func TestParseFuturesUserDataOrderEventTrade(t *testing.T) {
	event, err := ParseFuturesUserDataOrderEvent([]byte(`{
		"e": "ORDER_TRADE_UPDATE",
		"E": 1710000000456,
		"o": {
			"s": "ETHUSDT",
			"c": "futures-client-1",
			"S": "SELL",
			"ps": "BOTH",
			"o": "MARKET",
			"f": "GTC",
			"x": "TRADE",
			"X": "FILLED",
			"i": 123456789,
			"t": 67890,
			"q": "0.2",
			"p": "0",
			"ap": "3100",
			"l": "0.2",
			"L": "3100",
			"z": "0.2",
			"n": "0.04",
			"N": "USDT",
			"R": true
		}
	}`))
	if err != nil {
		t.Fatalf("ParseFuturesUserDataOrderEvent: %v", err)
	}

	if event.EventSource != "websocket" ||
		event.Symbol != "ETHUSDT" ||
		event.ClientOrderID != "futures-client-1" ||
		event.ExchangeOrderID != "123456789" ||
		event.ExchangeTradeID != "67890" ||
		event.Side != "SELL" ||
		event.PositionSide != "BOTH" ||
		event.OrderType != "MARKET" ||
		event.TimeInForce != "GTC" ||
		event.ExecutionType != "TRADE" ||
		event.OrderStatus != "FILLED" ||
		event.LastFilledQtyDecimal != "0.2" ||
		event.LastFilledPriceDecimal != "3100" ||
		event.LastQuoteQtyDecimal != "620" ||
		event.AccumulatedFilledQtyDecimal != "0.2" ||
		event.CumulativeQuoteQtyDecimal != "620" ||
		event.FeeDecimal != "0.04" ||
		event.FeeAsset != "USDT" ||
		!event.ReduceOnly {
		t.Fatalf("event = %+v", event)
	}
	wantTime := time.UnixMilli(1710000000456).UTC()
	if !event.EventTime.Equal(wantTime) {
		t.Fatalf("event time = %s, want %s", event.EventTime, wantTime)
	}
}

func TestParseFuturesUserDataOrderEventLiquidation(t *testing.T) {
	event, err := ParseFuturesUserDataOrderEvent([]byte(`{
		"e": "ORDER_TRADE_UPDATE",
		"E": 1710000000456,
		"o": {
			"s": "ETHUSDT",
			"c": "autoclose-1710000000",
			"S": "SELL",
			"ps": "BOTH",
			"o": "MARKET",
			"f": "GTC",
			"x": "CALCULATED",
			"X": "FILLED",
			"i": 123456789,
			"t": 67890,
			"q": "0.2",
			"p": "0",
			"ap": "3100",
			"l": "0.2",
			"L": "3100",
			"z": "0.2",
			"n": "0.04",
			"N": "USDT",
			"R": true
		}
	}`))
	if err != nil {
		t.Fatalf("ParseFuturesUserDataOrderEvent: %v", err)
	}

	if !event.Liquidation || event.LiquidationReason != "AUTO_CLOSE" {
		t.Fatalf("liquidation flags = (%v, %q), want (true, AUTO_CLOSE)", event.Liquidation, event.LiquidationReason)
	}
	if event.ExecutionType != "CALCULATED" || event.ClientOrderID != "autoclose-1710000000" {
		t.Fatalf("event = %+v", event)
	}
}

func TestParseFuturesUserDataOrderEventADLUsesOfficialShape(t *testing.T) {
	event, err := ParseFuturesUserDataOrderEvent([]byte(`{
		"e":"ORDER_TRADE_UPDATE","E":1710000000456,"o":{
			"s":"ETHUSDT","c":"adl-1710000000","S":"SELL","ps":"BOTH",
			"o":"ADL","f":"GTC","x":"CALCULATED","X":"FILLED","i":123456790,"t":67891,
			"q":"0.2","p":"0","ap":"3099.95","l":"0.2","z":"0.2","L":"3100",
			"n":"0","N":null,"R":true
		}
	}`))
	if err != nil {
		t.Fatalf("ParseFuturesUserDataOrderEvent: %v", err)
	}
	if !event.Liquidation || event.LiquidationReason != "ADL" || event.ExchangeOrderID != "123456790" ||
		event.OrderStatus != "FILLED" || event.LastQuoteQtyDecimal != "620" || event.CumulativeQuoteQtyDecimal != "619.99" {
		t.Fatalf("ADL event = %+v", event)
	}
}

func TestParseFuturesUserDataOrderEventValidatesOfficialPriceFields(t *testing.T) {
	for _, tc := range []struct {
		name    string
		price   string
		average string
	}{
		{name: "malformed order price", price: "bad", average: "3100"},
		{name: "malformed average price", price: "0", average: "bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := `{"e":"ORDER_TRADE_UPDATE","E":1710000000456,"o":{` +
				`"s":"ETHUSDT","c":"futures-official","S":"BUY","ps":"BOTH",` +
				`"o":"MARKET","f":"GTC","x":"TRADE","X":"FILLED","i":3,"t":4,` +
				`"q":"0.2","p":"` + tc.price + `","ap":"` + tc.average + `",` +
				`"l":"0.2","z":"0.2","L":"3100","n":"0.04","N":"USDT"}}`
			if _, err := ParseFuturesUserDataOrderEvent([]byte(payload)); err == nil {
				t.Fatal("expected official Futures price fact to be validated")
			}
		})
	}
}

func TestUserDataStreamParserDispatchesByMarket(t *testing.T) {
	spotEvent, known, err := NewUserDataStreamParser(domain.MarketSpot).ParseEvent([]byte(`{
		"e": "executionReport",
		"E": 1710000000123,
		"s": "ETHUSDT",
		"x": "TRADE",
		"X": "FILLED",
		"i": 1,
		"t": 2,
		"q": "0.1",
		"l": "0.1",
		"L": "3000",
		"Y": "300",
		"z": "0.1",
		"Z": "300",
		"n": "0.03",
		"N": "USDT"
	}`))
	if err != nil {
		t.Fatalf("ParseEvent(spot): %v", err)
	}
	if !known || spotEvent.Order == nil {
		t.Fatalf("spot event = %#v known=%t", spotEvent, known)
	}
	spot := *spotEvent.Order
	if spot.ExchangeOrderID != "1" || spot.ExchangeTradeID != "2" {
		t.Fatalf("spot event = %+v", spot)
	}

	futuresEvent, known, err := NewUserDataStreamParser(domain.MarketPerpetualFutures).ParseEvent([]byte(`{
		"e": "ORDER_TRADE_UPDATE",
		"E": 1710000000456,
		"o": {
			"s": "ETHUSDT",
			"x": "TRADE",
			"X": "FILLED",
			"i": 3,
			"t": 4,
			"q": "0.2",
			"p": "0",
			"ap": "3100",
			"l": "0.2",
			"L": "3100",
			"z": "0.2",
			"n": "0.04",
			"N": "USDT"
		}
	}`))
	if err != nil {
		t.Fatalf("ParseEvent(futures): %v", err)
	}
	if !known || futuresEvent.Order == nil {
		t.Fatalf("futures event = %#v known=%t", futuresEvent, known)
	}
	futures := *futuresEvent.Order
	if futures.ExchangeOrderID != "3" || futures.ExchangeTradeID != "4" {
		t.Fatalf("futures event = %+v", futures)
	}
}

func TestMockBinanceUserDataStreamPartialFillOrderConditionCombinations(t *testing.T) {
	cases := []struct {
		name             string
		market           domain.Market
		payload          string
		wantSymbol       string
		wantClientID     string
		wantOrderID      string
		wantTradeID      string
		wantSide         string
		wantPositionSide string
		wantOrderType    string
		wantTIF          string
		wantLastQty      string
		wantAccumQty     string
		wantFee          string
		wantReduceOnly   bool
	}{
		{
			name:          "spot limit gtc partial fill",
			market:        domain.MarketSpot,
			payload:       mockSpotUserDataPayload("spot-gtc-1", "BUY", "LIMIT", "GTC", "PARTIALLY_FILLED", 10001, 20001, "0.12", "360", "0.4", "1200", "0.036"),
			wantSymbol:    "ETHUSDT",
			wantClientID:  "spot-gtc-1",
			wantOrderID:   "10001",
			wantTradeID:   "20001",
			wantSide:      "BUY",
			wantOrderType: "LIMIT",
			wantTIF:       "GTC",
			wantLastQty:   "0.12",
			wantAccumQty:  "0.4",
			wantFee:       "0.036",
		},
		{
			name:          "spot post-only limit maker partial fill",
			market:        domain.MarketSpot,
			payload:       mockSpotUserDataPayload("spot-maker-1", "SELL", "LIMIT_MAKER", "GTC", "PARTIALLY_FILLED", 10002, 20002, "0.05", "150", "0.15", "450", "0.015"),
			wantSymbol:    "ETHUSDT",
			wantClientID:  "spot-maker-1",
			wantOrderID:   "10002",
			wantTradeID:   "20002",
			wantSide:      "SELL",
			wantOrderType: "LIMIT_MAKER",
			wantTIF:       "GTC",
			wantLastQty:   "0.05",
			wantAccumQty:  "0.15",
			wantFee:       "0.015",
		},
		{
			name:             "futures ioc limit partial fill",
			market:           domain.MarketPerpetualFutures,
			payload:          mockFuturesUserDataPayload("futures-ioc-1", "BUY", "BOTH", "LIMIT", "IOC", "PARTIALLY_FILLED", false, 11001, 21001, "0.2", "0.2", "0.12"),
			wantSymbol:       "ETHUSDT",
			wantClientID:     "futures-ioc-1",
			wantOrderID:      "11001",
			wantTradeID:      "21001",
			wantSide:         "BUY",
			wantPositionSide: "BOTH",
			wantOrderType:    "LIMIT",
			wantTIF:          "IOC",
			wantLastQty:      "0.2",
			wantAccumQty:     "0.2",
			wantFee:          "0.12",
		},
		{
			name:             "futures post-only gtx partial fill",
			market:           domain.MarketPerpetualFutures,
			payload:          mockFuturesUserDataPayload("futures-gtx-1", "SELL", "BOTH", "LIMIT", "GTX", "PARTIALLY_FILLED", false, 11002, 21002, "0.15", "0.45", "0.09"),
			wantSymbol:       "ETHUSDT",
			wantClientID:     "futures-gtx-1",
			wantOrderID:      "11002",
			wantTradeID:      "21002",
			wantSide:         "SELL",
			wantPositionSide: "BOTH",
			wantOrderType:    "LIMIT",
			wantTIF:          "GTX",
			wantLastQty:      "0.15",
			wantAccumQty:     "0.45",
			wantFee:          "0.09",
		},
		{
			name:             "futures gtd reduce-only partial fill",
			market:           domain.MarketPerpetualFutures,
			payload:          mockFuturesUserDataPayload("futures-gtd-1", "BUY", "SHORT", "LIMIT", "GTD", "PARTIALLY_FILLED", true, 11003, 21003, "0.3", "0.3", "0.18"),
			wantSymbol:       "ETHUSDT",
			wantClientID:     "futures-gtd-1",
			wantOrderID:      "11003",
			wantTradeID:      "21003",
			wantSide:         "BUY",
			wantPositionSide: "SHORT",
			wantOrderType:    "LIMIT",
			wantTIF:          "GTD",
			wantLastQty:      "0.3",
			wantAccumQty:     "0.3",
			wantFee:          "0.18",
			wantReduceOnly:   true,
		},
		{
			name:             "futures market reduce-only partial fill",
			market:           domain.MarketPerpetualFutures,
			payload:          mockFuturesUserDataPayload("futures-market-1", "SELL", "BOTH", "MARKET", "GTC", "PARTIALLY_FILLED", true, 11004, 21004, "0.4", "0.4", "0.24"),
			wantSymbol:       "ETHUSDT",
			wantClientID:     "futures-market-1",
			wantOrderID:      "11004",
			wantTradeID:      "21004",
			wantSide:         "SELL",
			wantPositionSide: "BOTH",
			wantOrderType:    "MARKET",
			wantTIF:          "GTC",
			wantLastQty:      "0.4",
			wantAccumQty:     "0.4",
			wantFee:          "0.24",
			wantReduceOnly:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			event, known, err := NewUserDataStreamParser(tc.market).ParseEvent([]byte(tc.payload))
			if err != nil {
				t.Fatalf("ParseEvent: %v", err)
			}
			if !known || event.Order == nil {
				t.Fatalf("event = %#v known=%t", event, known)
			}
			assertMockPartialFillEvent(t, *event.Order, tc.wantSymbol, tc.wantClientID, tc.wantOrderID, tc.wantTradeID, tc.wantSide, tc.wantPositionSide, tc.wantOrderType, tc.wantTIF, tc.wantLastQty, tc.wantAccumQty, tc.wantFee, tc.wantReduceOnly)
		})
	}
}

func TestMockBinanceUserDataStreamRejectsFOKPartialFill(t *testing.T) {
	cases := []struct {
		name    string
		market  domain.Market
		payload string
	}{
		{
			name:    "spot fok partial fill",
			market:  domain.MarketSpot,
			payload: mockSpotUserDataPayload("spot-fok-1", "BUY", "LIMIT", "FOK", "PARTIALLY_FILLED", 12000, 22000, "0.1", "300", "0.1", "300", "0.06"),
		},
		{
			name:    "futures fok partial fill",
			market:  domain.MarketPerpetualFutures,
			payload: mockFuturesUserDataPayload("futures-fok-1", "BUY", "BOTH", "LIMIT", "FOK", "PARTIALLY_FILLED", false, 12001, 22001, "0.1", "0.1", "0.06"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := NewUserDataStreamParser(tc.market).ParseEvent([]byte(tc.payload))
			if err == nil {
				t.Fatal("expected FOK partial-fill websocket payload to be rejected")
			}
			if !strings.Contains(err.Error(), "FOK") || !strings.Contains(err.Error(), "PARTIALLY_FILLED") {
				t.Fatalf("error = %q, want FOK/PARTIALLY_FILLED context", err.Error())
			}
		})
	}
}

func mockSpotUserDataPayload(clientID, side, orderType, tif, status string, orderID, tradeID int64, lastQty, lastQuote, accumQty, cumulativeQuote, fee string) string {
	return `{
		"e": "executionReport",
		"E": 1710000000123,
		"s": "ETHUSDT",
		"c": "` + clientID + `",
		"S": "` + side + `",
		"o": "` + orderType + `",
		"f": "` + tif + `",
		"x": "TRADE",
		"X": "` + status + `",
		"i": ` + int64Text(orderID) + `,
		"t": ` + int64Text(tradeID) + `,
		"q": "1",
		"l": "` + lastQty + `",
		"L": "3000",
		"Y": "` + lastQuote + `",
		"z": "` + accumQty + `",
		"Z": "` + cumulativeQuote + `",
		"n": "` + fee + `",
		"N": "USDT"
	}`
}

func mockFuturesUserDataPayload(clientID, side, positionSide, orderType, tif, status string, reduceOnly bool, orderID, tradeID int64, lastQty, accumQty, fee string) string {
	reduceOnlyText := "false"
	if reduceOnly {
		reduceOnlyText = "true"
	}
	return `{
		"e": "ORDER_TRADE_UPDATE",
		"E": 1710000000456,
		"o": {
			"s": "ETHUSDT",
			"c": "` + clientID + `",
			"S": "` + side + `",
			"ps": "` + positionSide + `",
			"o": "` + orderType + `",
			"f": "` + tif + `",
			"x": "TRADE",
			"X": "` + status + `",
			"i": ` + int64Text(orderID) + `,
			"t": ` + int64Text(tradeID) + `,
			"q": "1",
			"p": "3000",
			"ap": "3000",
			"l": "` + lastQty + `",
			"L": "3000",
			"z": "` + accumQty + `",
			"n": "` + fee + `",
			"N": "USDT",
			"R": ` + reduceOnlyText + `
		}
	}`
}

func assertMockPartialFillEvent(
	t *testing.T,
	event adapter.UserDataOrderEvent,
	wantSymbol, wantClientID, wantOrderID, wantTradeID, wantSide, wantPositionSide, wantOrderType, wantTIF string,
	wantLastQty, wantAccumQty, wantFee string,
	wantReduceOnly bool,
) {
	t.Helper()
	if event.EventSource != "websocket" ||
		event.Symbol != wantSymbol ||
		event.ClientOrderID != wantClientID ||
		event.ExchangeOrderID != wantOrderID ||
		event.ExchangeTradeID != wantTradeID ||
		event.Side != wantSide ||
		event.PositionSide != wantPositionSide ||
		event.OrderType != wantOrderType ||
		event.TimeInForce != wantTIF ||
		event.ExecutionType != "TRADE" ||
		event.OrderStatus != "PARTIALLY_FILLED" ||
		event.LastFilledQtyDecimal != wantLastQty ||
		event.AccumulatedFilledQtyDecimal != wantAccumQty ||
		event.LastFilledPriceDecimal != "3000" ||
		event.FeeDecimal != wantFee ||
		event.FeeAsset != "USDT" ||
		event.ReduceOnly != wantReduceOnly {
		t.Fatalf("event = %+v", event)
	}
}

func int64Text(value int64) string {
	return strconv.FormatInt(value, 10)
}
