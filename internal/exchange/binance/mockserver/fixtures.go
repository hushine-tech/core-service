package mockserver

import (
	"encoding/json"
	"math/big"
	"strings"
)

// SpotAccountFixture mirrors the signed Binance GET /api/v3/account response.
// Decimal balance strings are retained verbatim so tests can catch precision loss.
type SpotAccountFixture struct {
	CanTrade    bool
	AccountType string
	Permissions []string
	Balances    []SpotBalanceFixture
}

type SpotBalanceFixture struct {
	Asset  string
	Free   string
	Locked string
}

// SpotSymbolFixture mirrors the public Binance GET /api/v3/exchangeInfo
// symbol object. Exact decimal strings are deliberately not converted to
// floats so risk tests observe the same contract as Binance clients.
type SpotSymbolFixture struct {
	Symbol              string                    `json:"symbol"`
	Status              string                    `json:"status"`
	BaseAsset           string                    `json:"baseAsset"`
	BaseAssetPrecision  int32                     `json:"baseAssetPrecision"`
	QuoteAsset          string                    `json:"quoteAsset"`
	QuoteAssetPrecision int32                     `json:"quoteAssetPrecision"`
	OrderTypes          []string                  `json:"orderTypes"`
	SpotTradingAllowed  bool                      `json:"isSpotTradingAllowed"`
	Permissions         []string                  `json:"permissions"`
	PermissionSets      [][]string                `json:"permissionSets"`
	Filters             []SpotSymbolFilterFixture `json:"filters"`
}

type SpotSymbolFilterFixture struct {
	FilterType          string `json:"filterType"`
	MinPrice            string `json:"minPrice,omitempty"`
	MaxPrice            string `json:"maxPrice,omitempty"`
	TickSize            string `json:"tickSize,omitempty"`
	MinQty              string `json:"minQty,omitempty"`
	MaxQty              string `json:"maxQty,omitempty"`
	StepSize            string `json:"stepSize,omitempty"`
	MinNotional         string `json:"minNotional,omitempty"`
	MaxNotional         string `json:"maxNotional,omitempty"`
	MultiplierUp        string `json:"multiplierUp,omitempty"`
	MultiplierDown      string `json:"multiplierDown,omitempty"`
	BidMultiplierUp     string `json:"bidMultiplierUp,omitempty"`
	BidMultiplierDown   string `json:"bidMultiplierDown,omitempty"`
	AskMultiplierUp     string `json:"askMultiplierUp,omitempty"`
	AskMultiplierDown   string `json:"askMultiplierDown,omitempty"`
	ApplyToMarket       bool   `json:"applyToMarket,omitempty"`
	ApplyMinToMarket    bool   `json:"applyMinToMarket,omitempty"`
	ApplyMaxToMarket    bool   `json:"applyMaxToMarket,omitempty"`
	AvgPriceMins        int32  `json:"avgPriceMins,omitempty"`
	Limit               int64  `json:"limit,omitempty"`
	MaxPosition         string `json:"maxPosition,omitempty"`
	MaxNumOrders        int64  `json:"maxNumOrders,omitempty"`
	MaxNumAlgoOrders    int64  `json:"maxNumAlgoOrders,omitempty"`
	MaxNumIcebergOrders int64  `json:"maxNumIcebergOrders,omitempty"`
	MaxNumOrderAmends   int64  `json:"maxNumOrderAmends,omitempty"`
	MaxNumOrderLists    int64  `json:"maxNumOrderLists,omitempty"`
}

func FuturesOrderTradeUpdate(event BinanceOrderEvent) []byte {
	origQty := exactOrFloat(event.OrigQtyDecimal, event.OrigQty)
	price := exactOrFloat(event.PriceDecimal, event.Price)
	lastQty := exactOrFloat(event.LastFilledQtyDecimal, event.LastFilledQty)
	lastPrice := exactOrFloat(event.LastFilledPriceDecimal, event.LastFilledPrice)
	accumulatedQty := exactOrFloat(event.AccumulatedFilledQtyDecimal, event.AccumulatedFilledQty)
	cumulativeQuote := exactOrProduct(event.CumulativeQuoteQtyDecimal, accumulatedQty, lastPrice, event.CumulativeQuoteQty)
	payload := map[string]any{
		"e": "ORDER_TRADE_UPDATE",
		"E": nowMillis(event.EventTime),
		"o": map[string]any{
			"s":  event.Symbol,
			"c":  event.ClientOrderID,
			"S":  event.Side,
			"ps": event.PositionSide,
			"o":  event.OrderType,
			"f":  event.TimeInForce,
			"x":  event.ExecutionType,
			"X":  event.OrderStatus,
			"i":  formatOrderID(event.ExchangeOrderID),
			"t":  formatTradeID(event.ExchangeTradeID),
			"q":  origQty,
			"p":  price,
			"l":  lastQty,
			"L":  lastPrice,
			"z":  accumulatedQty,
			"Z":  cumulativeQuote,
			"n":  exactOrFloat(event.FeeDecimal, event.Fee),
			"N":  event.FeeAsset,
			"R":  event.ReduceOnly,
		},
	}
	encoded, _ := json.Marshal(payload)
	return encoded
}

func SpotExecutionReport(event BinanceOrderEvent) []byte {
	origQty := exactOrFloat(event.OrigQtyDecimal, event.OrigQty)
	price := exactOrFloat(event.PriceDecimal, event.Price)
	lastQty := exactOrFloat(event.LastFilledQtyDecimal, event.LastFilledQty)
	lastPrice := exactOrFloat(event.LastFilledPriceDecimal, event.LastFilledPrice)
	lastQuote := exactOrProduct(event.LastQuoteQtyDecimal, lastQty, lastPrice, event.LastQuoteQty)
	accumulatedQty := exactOrFloat(event.AccumulatedFilledQtyDecimal, event.AccumulatedFilledQty)
	cumulativeQuote := exactOrProduct(event.CumulativeQuoteQtyDecimal, accumulatedQty, lastPrice, event.CumulativeQuoteQty)
	payload := map[string]any{
		"e": "executionReport",
		"E": nowMillis(event.EventTime),
		"s": event.Symbol,
		"c": event.ClientOrderID,
		"S": event.Side,
		"o": event.OrderType,
		"f": event.TimeInForce,
		"x": event.ExecutionType,
		"X": event.OrderStatus,
		"q": origQty,
		"p": price,
		"i": formatOrderID(event.ExchangeOrderID),
		"t": formatTradeID(event.ExchangeTradeID),
		"l": lastQty,
		"L": lastPrice,
		"Y": lastQuote,
		"z": accumulatedQty,
		"Z": cumulativeQuote,
		"n": exactOrFloat(event.FeeDecimal, event.Fee),
		"N": event.FeeAsset,
	}
	encoded, _ := json.Marshal(payload)
	return encoded
}

func exactOrFloat(exact string, fallback float64) string {
	if value := strings.TrimSpace(exact); value != "" {
		return value
	}
	return formatFloat(fallback)
}

func exactOrProduct(exact, left, right string, fallback float64) string {
	if value := strings.TrimSpace(exact); value != "" {
		return value
	}
	leftRat, leftOK := new(big.Rat).SetString(strings.TrimSpace(left))
	rightRat, rightOK := new(big.Rat).SetString(strings.TrimSpace(right))
	if leftOK && rightOK {
		return new(big.Rat).Mul(leftRat, rightRat).FloatString(decimalScale(left) + decimalScale(right))
	}
	return formatFloat(fallback)
}

func decimalScale(value string) int {
	value = strings.TrimSpace(value)
	dot := strings.IndexByte(value, '.')
	if dot < 0 {
		return 0
	}
	return len(value) - dot - 1
}
