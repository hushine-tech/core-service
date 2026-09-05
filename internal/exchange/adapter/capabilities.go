package adapter

import (
	"context"
	"encoding/json"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

// Route binds a capability implementation to one concrete Venue route.
type Route struct {
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
}

// ImplementationRoute selects reusable stateless exchange implementations.
// Credentials and account state remain request-scoped and are never stored in
// this key.
type ImplementationRoute struct {
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
}

func (r Route) Implementation() ImplementationRoute {
	return ImplementationRoute{
		Exchange:    r.Exchange,
		Environment: r.Environment,
		Market:      r.Market,
	}
}

func (r ImplementationRoute) Bind(venueID int64) Route {
	return Route{
		VenueID:     venueID,
		Exchange:    r.Exchange,
		Environment: r.Environment,
		Market:      r.Market,
	}
}

type ParsedCredential struct {
	Exchange    domain.Exchange
	Environment domain.Environment
	Raw         json.RawMessage
	Metadata    map[string]string
}

type PortfolioSnapshotRequest struct {
	UserID       int64
	PortfolioID  int64
	VenueID      int64
	Exchange     domain.Exchange
	Environment  domain.Environment
	Market       domain.Market
	MarginMode   string
	PositionMode string
	Credential   ParsedCredential
	Symbols      []string
}

type PortfolioSnapshot struct {
	UserID           int64
	PortfolioID      int64
	VenueID          int64
	Exchange         domain.Exchange
	Environment      domain.Environment
	Market           domain.Market
	TotalValue       float64
	WalletBalance    float64
	AvailableBalance float64
	Balances         []BalanceEntry
	Positions        []PositionEntry
	SpotSymbols      []SpotSymbolMetadata
	SpotAccount      *SpotAccountCapability
	VenueSnapshots   []PortfolioSnapshot
	OnlineInfo       *domain.OnlinePortfolioInfo
	UpdatedAt        time.Time
	RawPayload       json.RawMessage
}

type BalanceEntry struct {
	Asset            string
	WalletBalance    float64
	AvailableBalance float64
	Locked           float64
	ValueUSDT        float64
	AvailableDecimal string
	LockedDecimal    string
	WalletDecimal    string
}

type SpotSymbolMetadata struct {
	Symbol              string
	Status              string
	BaseAsset           string
	QuoteAsset          string
	BaseAssetPrecision  int32
	QuoteAssetPrecision int32
	SpotTradingAllowed  bool
	PermissionSets      [][]string
	OrderTypes          []string
	Filters             []SymbolFilter
	SnapshotTime        time.Time
}

type SymbolFilter struct {
	FilterType                                        string
	MinPrice, MaxPrice, TickSize                      string
	MinQty, MaxQty, StepSize                          string
	MinNotional, MaxNotional                          string
	MultiplierUp, MultiplierDown                      string
	BidMultiplierUp, BidMultiplierDown                string
	AskMultiplierUp, AskMultiplierDown                string
	ApplyToMarket, ApplyMinToMarket, ApplyMaxToMarket bool
	AvgPriceMins                                      int32
	Limit                                             int64
	MaxPosition                                       string
	MaxNumOrders, MaxNumAlgoOrders                    int64
	MaxNumIcebergOrders, MaxNumOrderAmends            int64
	MaxNumOrderLists                                  int64
	RawJSON                                           string
}

type SpotAccountCapability struct {
	CanTrade    bool
	AccountType string
	Permissions []string
}

type PositionEntry struct {
	VenueID          int64
	Symbol           string
	PositionSide     string
	SignedQtyDecimal string
	Qty              float64
	EntryPrice       float64
	MarkPrice        float64
	UnrealizedPnl    float64
	MarginBalance    float64
	LiquidationPrice float64
}

type SymbolRulesRequest struct {
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	Credential  ParsedCredential
	Symbols     []string
}

type SymbolRules struct {
	Symbols []SymbolRule
}

type SymbolRule struct {
	Symbol      string
	Market      domain.Market
	MinQty      float64
	StepSize    float64
	MinNotional float64
	TickSize    float64
}

// SpotSymbolRule retains the exact Binance exchangeInfo contract. Numeric
// limits remain decimal strings until the Spot risk layer applies them.
type SpotSymbolRule struct {
	Symbol              string
	Status              string
	BaseAsset           string
	QuoteAsset          string
	BaseAssetPrecision  int32
	QuoteAssetPrecision int32
	SpotTradingAllowed  bool
	PermissionSets      [][]string
	OrderTypes          []string
	Filters             []SymbolFilter
}

type AssetFilter struct {
	FilterType string
	Asset      string
	Limit      string
}

type AccountFilterSnapshot struct {
	ExchangeFilters []SymbolFilter
	SymbolFilters   []SymbolFilter
	AssetFilters    []AssetFilter
}

type SpotSymbolRulesSnapshotRequest struct {
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	Credential  ParsedCredential
	Symbols     []string
	Endpoint    string
}

type SpotSymbolRulesSnapshot struct {
	RulesBySymbol  map[string]SpotSymbolRule
	AccountFilters AccountFilterSnapshot
	ReadAt         time.Time
	Endpoint       string
	Environment    domain.Environment
}

type SpotOpenOrderFact struct {
	Symbol             string
	Side               string
	OrigQtyDecimal     string
	ExecutedQtyDecimal string
}

type SpotRiskFactsRequest struct {
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	Symbol      string
	Credential  ParsedCredential
}

type SpotRiskFactsSnapshot struct {
	Rule                  SpotSymbolRule
	AccountFilters        AccountFilterSnapshot
	ReferencePriceDecimal string
	AveragePriceDecimal   string
	AveragePriceMins      int32
	OpenOrders            []SpotOpenOrderFact
	ReadAt                time.Time
}

type FuturesLeverageRequest struct {
	UserID      int64
	PortfolioID int64
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	Symbol      string
	Leverage    int32
	Credential  ParsedCredential
}

type FuturesLeverageState struct {
	Symbol     string
	Leverage   int32
	MarginType string
}

// FuturesModeRequest identifies one route-bound Futures mode read. Position
// mode is account-wide; Symbol is required only for the per-symbol margin-mode
// read.
type FuturesModeRequest struct {
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	Symbol      string
	Credential  ParsedCredential
}

const (
	FuturesLeverageStatusUnchanged      = "unchanged"
	FuturesLeverageStatusChangeRequired = "change_required"
	FuturesLeverageStatusReadFailed     = "read_failed"
	FuturesLeverageStatusUnsupported    = "unsupported"
	FuturesLeverageStatusConfirmed      = "confirmed"
	FuturesLeverageStatusSetFailed      = "set_failed"
	FuturesLeverageStatusConfirmFailed  = "confirm_failed"
	FuturesLeverageStatusRolledBack     = "rolled_back"
	FuturesLeverageStatusRollbackFailed = "rollback_failed"
	FuturesLeverageStatusUnknown        = "unknown"
)

type OrderRequest struct {
	UserID           int64
	PortfolioID      int64
	VenueID          int64
	Exchange         domain.Exchange
	Environment      domain.Environment
	Market           domain.Market
	Symbol           string
	Side             string
	PositionSide     string
	MarginMode       domain.MarginMode
	PositionMode     domain.PositionMode
	OrderType        string
	TimeInForce      string
	PostOnly         bool
	GoodTillDate     *time.Time
	ReduceOnly       bool
	QtyDecimal       string
	PriceDecimal     *string
	MarkPriceDecimal string
	DefaultFeeRate   float64
	SlippageBps      float64
	ClientOrderID    string
	Credential       ParsedCredential
}

type OrderCapability struct {
	Market             domain.Market
	OrderTypes         []string
	TimeInForce        []string
	SupportsPostOnly   bool
	SupportsGTD        bool
	SupportsReduceOnly bool
}

type OrderResult struct {
	ExchangeOrderID           string
	ClientOrderID             string
	Symbol                    string
	Side                      string
	PositionSide              string
	OrderType                 string
	TimeInForce               string
	Status                    string
	OrigQtyDecimal            string
	ExecutedQtyDecimal        string
	RemainingQtyDecimal       string
	AvgPriceDecimal           string
	PriceDecimal              *string
	CumulativeQuoteQtyDecimal string
	Fills                     []FillDelta
	ErrorMessage              string
	FillPending               bool
}

type RecoverySnapshotRequest struct {
	PortfolioID     int64
	VenueID         int64
	Exchange        domain.Exchange
	Environment     domain.Environment
	Market          domain.Market
	Symbol          string
	Side            string
	OrigQtyDecimal  string
	ClientOrderID   string
	ExchangeOrderID string
	Credential      ParsedCredential
}

type OrderState struct {
	ExchangeOrderID           string
	ClientOrderID             string
	Symbol                    string
	Side                      string
	Status                    string
	OrigQtyDecimal            string
	ExecutedQtyDecimal        string
	RemainingQtyDecimal       string
	AvgPriceDecimal           string
	PriceDecimal              *string
	CumulativeQuoteQtyDecimal string
	UpdatedAt                 time.Time
}

type FillDelta struct {
	ExchangeTradeID  string
	ExchangeOrderID  string
	Symbol           string
	QtyDecimal       string
	FillPriceDecimal string
	FeeDecimal       string
	QuoteQtyDecimal  string
	FeeAsset         string
	FeeMissing       bool
	TradeTime        time.Time
	ExecutionMark    *ExecutionMark
}

// ExecutionMark is an auditable sampled public-price fact associated with a
// fill. It is not the exchange matching engine's exact millisecond mark.
type ExecutionMark struct {
	PriceDecimal string    `json:"price_decimal"`
	ObservedAt   time.Time `json:"observed_at"`
	ReceivedAt   time.Time `json:"received_at"`
	Source       string    `json:"source"`
}

type CancelOrderRequest struct {
	PortfolioID     int64
	VenueID         int64
	Exchange        domain.Exchange
	Environment     domain.Environment
	Market          domain.Market
	Symbol          string
	ClientOrderID   string
	ExchangeOrderID string
	Credential      ParsedCredential
}

type CancelOrderResult struct {
	ExchangeOrderID string
	ClientOrderID   string
	Symbol          string
	Status          string
	CancelledAt     time.Time
}

type UserDataStreamRequest struct {
	UserID      int64
	PortfolioID int64
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
	Credential  ParsedCredential
	// Recover runs after a newly established stream is subscribed and buffering,
	// but before buffered events are delivered. It closes the disconnect/recovery
	// race without moving exchange credentials into a consumer.
	Recover func(context.Context) error
	// Ready is called after recovery and buffered-event drain complete.
	Ready func()
}

type UserDataOrderEvent struct {
	EventSource                 string
	EventTime                   time.Time
	TradeTime                   time.Time
	Symbol                      string
	ClientOrderID               string
	ExchangeOrderID             string
	ExchangeTradeID             string
	Side                        string
	PositionSide                string
	OrderType                   string
	TimeInForce                 string
	OrderStatus                 string
	ExecutionType               string
	LastFilledQtyDecimal        string
	LastFilledPriceDecimal      string
	LastQuoteQtyDecimal         string
	AccumulatedFilledQtyDecimal string
	CumulativeQuoteQtyDecimal   string
	OrigQtyDecimal              string
	RemainingQtyDecimal         string
	FeeDecimal                  string
	FeeAsset                    string
	ReduceOnly                  bool
	Liquidation                 bool
	LiquidationReason           string
	ExecutionMark               *ExecutionMark
}

type CredentialValidator interface {
	ValidateCredential(ctx context.Context, raw json.RawMessage) (ParsedCredential, error)
}

type PortfolioSnapshotReader interface {
	ReadPortfolioSnapshot(ctx context.Context, req PortfolioSnapshotRequest) (PortfolioSnapshot, error)
}

type SymbolRulesReader interface {
	ReadSymbolRules(ctx context.Context, req SymbolRulesRequest) (SymbolRules, error)
}

type SpotSymbolRulesSnapshotReader interface {
	ReadSpotSymbolRulesSnapshot(ctx context.Context, req SpotSymbolRulesSnapshotRequest) (SpotSymbolRulesSnapshot, error)
}

type SpotRiskFactsReader interface {
	ReadSpotRiskFacts(ctx context.Context, req SpotRiskFactsRequest) (SpotRiskFactsSnapshot, error)
}

type FuturesLeverageManager interface {
	GetFuturesLeverage(ctx context.Context, req FuturesLeverageRequest) (FuturesLeverageState, error)
	SetFuturesLeverage(ctx context.Context, req FuturesLeverageRequest) (FuturesLeverageState, error)
}

// FuturesModeReader reads the effective Futures trading modes without
// changing exchange configuration.
type FuturesModeReader interface {
	GetFuturesPositionMode(ctx context.Context, req FuturesModeRequest) (string, error)
	GetFuturesSymbolMarginMode(ctx context.Context, req FuturesModeRequest) (string, error)
}

type OrderExecutor interface {
	PlaceOrder(ctx context.Context, req OrderRequest) (OrderResult, error)
}

type OrderCapabilityProvider interface {
	OrderCapability(ctx context.Context, credential ParsedCredential) (OrderCapability, error)
}

type OrderStateReader interface {
	QueryRecoverySnapshot(ctx context.Context, req RecoverySnapshotRequest) (OrderState, []FillDelta, error)
}

type OrderCanceller interface {
	CancelOrder(ctx context.Context, req CancelOrderRequest) (CancelOrderResult, error)
}

type UserDataStream interface {
	Listen(ctx context.Context, req UserDataStreamRequest, handle func(context.Context, UserDataEvent) error) error
}

type UserDataStreamFactory interface {
	UserDataStream() (UserDataStream, error)
}

type IncomeHistoryReaderFactory interface {
	IncomeHistoryReader() (IncomeHistoryReader, error)
}

type FundingFactReaderFactory interface {
	FundingFactReader() (FundingFactReader, error)
}

type FundingSettlementCalculatorFactory interface {
	FundingSettlementCalculator() (FundingSettlementCalculator, error)
}

type FuturesLeverageManagerFactory interface {
	FuturesLeverageManager() (FuturesLeverageManager, error)
}

type FuturesModeReaderFactory interface {
	FuturesModeReader() (FuturesModeReader, error)
}

type SpotSymbolRulesSnapshotReaderFactory interface {
	SpotSymbolRulesSnapshotReader() (SpotSymbolRulesSnapshotReader, error)
}

type SpotRiskFactsReaderFactory interface {
	SpotRiskFactsReader() (SpotRiskFactsReader, error)
}
