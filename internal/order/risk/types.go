package risk

import (
	"context"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type DecisionStatus string

const (
	DecisionAllow  DecisionStatus = "ALLOW"
	DecisionReject DecisionStatus = "REJECT"
)

type Violation struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type Decision struct {
	Status     DecisionStatus `json:"status"`
	ReasonCode string         `json:"reason_code,omitempty"`
	Violations []Violation    `json:"violations,omitempty"`
	Warnings   []Violation    `json:"warnings,omitempty"`
	ReviewedAt time.Time      `json:"reviewed_at"`
}

type RouteKey struct {
	PortfolioID int64
	VenueID     int64
	UserID      int64
	Environment int32
	Exchange    int32
	Market      int32
}

type PendingRouteKey struct {
	PortfolioID  int64
	VenueID      int64
	Environment  int32
	Exchange     int32
	Market       int32
	PositionSide portfoliov1.FuturesPositionSide
	Symbol       string
}

type SnapshotRequest struct {
	RouteKey
	Symbol string
}

type SessionConfigRequest struct {
	RouteKey
	SessionID string
	Symbol    string
}

type SessionConfig struct {
	Leverage float64
}

type ReviewRequest struct {
	PortfolioID        int64
	VenueID            int64
	UserID             int64
	SessionID          string
	Environment        int32
	Exchange           int32
	Market             int32
	PositionSide       portfoliov1.FuturesPositionSide
	Symbol             string
	Side               string
	QtyDecimal         string
	PriceDecimal       *string
	MarkPriceDecimal   string
	SpotRiskSnapshotID string
	SpotFacts          *SpotRiskFacts
	// TrustedSpotFacts is set only by Core order admission after loading the
	// facts through its configured SpotFactsReader. Any caller that merely
	// attaches SpotFacts must still be reconciled against the configured
	// authoritative reader.
	TrustedSpotFacts bool
	Credential       adapter.ParsedCredential
	OrderType        string
	TimeInForce      string
	PostOnly         bool
	GoodTillDate     *time.Time
	ReduceOnly       bool
}

type Balance struct {
	Asset            string
	Available        float64
	Locked           float64
	AvailableDecimal string
	LockedDecimal    string
}

type SpotOpenOrder struct {
	Symbol             string
	Side               string
	OrigQtyDecimal     string
	ExecutedQtyDecimal string
}

type SpotRiskFacts struct {
	SnapshotID            string
	CapturedAt            time.Time
	OrderTarget           bool `json:"order_target,omitempty"`
	Metadata              adapter.SpotSymbolRule
	ExchangeFilters       []adapter.SymbolFilter
	SymbolFilters         []adapter.SymbolFilter
	AssetFilters          []adapter.AssetFilter
	ReferencePriceDecimal string
	AveragePriceDecimal   string
	AveragePriceMins      int32
	OpenOrders            []SpotOpenOrder
}

type Position struct {
	Symbol       string
	PositionSide string
	Qty          float64
}

type FuturesRiskMetadata struct {
	Symbol             string
	ConfiguredLeverage float64
	StepSize           float64
	TickSize           float64
	MinQty             float64
	MinNotional        float64
}

type Snapshot struct {
	AvailableBalance    float64
	Balances            []Balance
	Positions           []Position
	FuturesRiskMetadata []FuturesRiskMetadata
}

type Gate interface {
	Review(ctx context.Context, req ReviewRequest) (Decision, error)
}

type CapabilityReader interface {
	ReadOrderCapability(ctx context.Context, route RouteKey) (adapter.OrderCapability, error)
}

type SnapshotReader interface {
	ReadSnapshot(ctx context.Context, req SnapshotRequest) (Snapshot, error)
}

type PendingReader interface {
	HasPendingRoute(ctx context.Context, key PendingRouteKey) (bool, error)
}

type SymbolRulesReader interface {
	ReadSymbolRules(ctx context.Context, req SnapshotRequest) ([]FuturesRiskMetadata, error)
}

type SpotFactsReader interface {
	ReadSpotRiskFacts(ctx context.Context, req ReviewRequest) (SpotRiskFacts, error)
}

type SessionConfigReader interface {
	ReadSessionConfig(ctx context.Context, req SessionConfigRequest) (SessionConfig, error)
}
