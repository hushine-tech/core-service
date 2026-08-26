package mockserver

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type BinanceIncome struct {
	Symbol     string
	IncomeType string
	Income     string
	Asset      string
	Info       string
	Time       time.Time
	TranID     string
}

type BinanceIncomePage struct {
	Rows       []BinanceIncome
	RawRows    [][]byte
	Status     int
	RetryAfter string
	Delay      time.Duration
}

func (p BinanceIncomePage) normalizedStatus() int {
	if p.Status == 0 {
		return http.StatusOK
	}
	return p.Status
}

type BinanceAccountUpdate struct {
	EventTime       time.Time
	TransactionTime time.Time
	Reason          string
	Balances        []BinanceAccountBalance
	Positions       []BinanceAccountPosition
}

type BinanceAccountBalance struct {
	Asset              string
	WalletBalance      string
	CrossWalletBalance string
	BalanceChange      string
}

type BinanceAccountPosition struct {
	Symbol                 string
	PositionAmount         string
	EntryPrice             string
	BreakEvenPrice         string
	AccumulatedRealizedPnl string
	UnrealizedPnl          string
	MarginType             string
	IsolatedWallet         string
	PositionSide           string
}

type BinanceAccountUpdateStep struct {
	Event             BinanceAccountUpdate
	Replay            bool
	BindOrderPosition bool
}

type accountUpdateFrame struct {
	payload json.RawMessage
	replay  bool
}

type SceneMode int

const (
	SceneNormalFill SceneMode = iota + 1
	ScenePartialNeverComplete
	ScenePartialThenWSFill
	SceneRestingNoFill
	ScenePostOnlyWouldTake
	SceneNoLiquidity
	SceneExchangeReject
	SceneRateLimit
	SceneTimeout
)

type Config struct {
	Scene3Delay      time.Duration
	Scene9Delay      time.Duration
	PartialFillRatio float64
	SpotAccount      SpotAccountFixture
	SpotSymbols      []SpotSymbolFixture
}

func normalizeConfig(cfg Config) Config {
	if cfg.Scene3Delay <= 0 {
		cfg.Scene3Delay = 120 * time.Second
	}
	if cfg.Scene9Delay <= 0 {
		cfg.Scene9Delay = 15 * time.Second
	}
	if cfg.PartialFillRatio <= 0 || cfg.PartialFillRatio >= 1 {
		cfg.PartialFillRatio = 0.2
	}
	if cfg.SpotAccount.AccountType == "" {
		cfg.SpotAccount.CanTrade = true
		cfg.SpotAccount.AccountType = "SPOT"
	}
	if cfg.SpotAccount.Permissions == nil {
		cfg.SpotAccount.Permissions = []string{"SPOT"}
	}
	if cfg.SpotSymbols == nil {
		cfg.SpotSymbols = defaultSpotSymbolFixtures()
	}
	return cfg
}

func defaultSpotSymbolFixtures() []SpotSymbolFixture {
	return []SpotSymbolFixture{
		defaultSpotSymbolFixture("BTCUSDT", "BTC"),
		defaultSpotSymbolFixture("ETHUSDT", "ETH"),
		defaultSpotSymbolFixture("ZECUSDT", "ZEC"),
	}
}

func defaultSpotSymbolFixture(symbol, baseAsset string) SpotSymbolFixture {
	return SpotSymbolFixture{
		Symbol:              symbol,
		Status:              "TRADING",
		BaseAsset:           baseAsset,
		BaseAssetPrecision:  8,
		QuoteAsset:          "USDT",
		QuoteAssetPrecision: 8,
		OrderTypes:          []string{"LIMIT", "MARKET"},
		SpotTradingAllowed:  true,
		Permissions:         []string{},
		PermissionSets:      [][]string{{"SPOT"}},
		Filters: []SpotSymbolFilterFixture{
			{FilterType: "PRICE_FILTER", MinPrice: "0.01000000", MaxPrice: "1000000.00000000", TickSize: "0.01000000"},
			{FilterType: "LOT_SIZE", MinQty: "0.00001000", MaxQty: "9000.00000000", StepSize: "0.00001000"},
			{FilterType: "MARKET_LOT_SIZE", MinQty: "0.00000000", MaxQty: "1000.00000000", StepSize: "0.00000000"},
			{FilterType: "NOTIONAL", MinNotional: "5.00000000", MaxNotional: "9000000.00000000", ApplyMinToMarket: true, AvgPriceMins: 5},
			{FilterType: "MAX_POSITION", MaxPosition: "100.00000000"},
			{FilterType: "MAX_NUM_ORDERS", MaxNumOrders: 200},
		},
	}
}

func sceneName(scene SceneMode) string {
	switch scene {
	case SceneNormalFill:
		return "normal_fill"
	case ScenePartialNeverComplete:
		return "partial_never_complete"
	case ScenePartialThenWSFill:
		return "partial_then_ws_fill"
	case SceneRestingNoFill:
		return "resting_no_fill"
	case ScenePostOnlyWouldTake:
		return "post_only_would_take"
	case SceneNoLiquidity:
		return "no_liquidity"
	case SceneExchangeReject:
		return "exchange_reject"
	case SceneRateLimit:
		return "rate_limit"
	case SceneTimeout:
		return "timeout"
	default:
		return "unknown"
	}
}

type EventKind string

const (
	EventAcceptNew            EventKind = "ACCEPT_NEW"
	EventWSPartialFill        EventKind = "WS_PARTIAL_FILL"
	EventWSFinalFill          EventKind = "WS_FINAL_FILL"
	EventRESTTradesIncomplete EventKind = "REST_TRADES_INCOMPLETE"
	EventRESTTradesComplete   EventKind = "REST_TRADES_COMPLETE"
	EventWSDuplicateEvent     EventKind = "WS_DUPLICATE_EVENT"
	EventOrderCanceled        EventKind = "ORDER_CANCELED"
	EventOrderExpired         EventKind = "ORDER_EXPIRED"
)

type BinanceScenario struct {
	Market                    domain.Market
	Symbol                    string
	Side                      string
	PositionSide              string
	OrderType                 string
	TimeInForce               string
	PostOnly                  bool
	ReduceOnly                bool
	OrigQty                   float64
	Price                     float64
	AveragePriceDecimal       string
	CumulativeQuoteQtyDecimal string
	Status                    string
	Events                    []BinanceOrderEventStep
	FundingAccountUpdates     []BinanceAccountUpdateStep
	FundingIncomePages        []BinanceIncomePage
}

type BinanceOrderEventStep struct {
	Kind  EventKind
	Fills []BinanceFill
	Delay time.Duration
}

type BinanceFill struct {
	TradeID         string
	Qty             float64
	Price           float64
	Fee             float64
	QuoteQtyDecimal string
	FeeDecimal      string
	FeeAsset        string
	Time            time.Time
}

type BinanceOrderEvent struct {
	Symbol                      string
	ClientOrderID               string
	ExchangeOrderID             string
	ExchangeTradeID             string
	Side                        string
	PositionSide                string
	OrderType                   string
	TimeInForce                 string
	ExecutionType               string
	OrderStatus                 string
	OrigQtyDecimal              string
	PriceDecimal                string
	AveragePriceDecimal         string
	LastFilledQtyDecimal        string
	LastFilledPriceDecimal      string
	LastQuoteQtyDecimal         string
	AccumulatedFilledQtyDecimal string
	CumulativeQuoteQtyDecimal   string
	FeeDecimal                  string
	FeeAsset                    string
	ReduceOnly                  bool
	EventTime                   time.Time
}
