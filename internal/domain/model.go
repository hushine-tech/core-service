package domain

import (
	"errors"
	"time"
)

// Environment is the portfolio-level runtime environment.
type Environment int16

const (
	EnvironmentBacktest Environment = 0
	EnvironmentDemo     Environment = 1
	EnvironmentLive     Environment = 2
)

func (e Environment) String() string {
	switch e {
	case EnvironmentBacktest:
		return "backtest"
	case EnvironmentDemo:
		return "demo"
	case EnvironmentLive:
		return "live"
	default:
		return "unknown"
	}
}

type Exchange int16

const (
	ExchangeBinance Exchange = 1
	ExchangeOKX     Exchange = 2
)

func (e Exchange) String() string {
	switch e {
	case ExchangeBinance:
		return "binance"
	case ExchangeOKX:
		return "okx"
	default:
		return "unknown"
	}
}

type Market int16

const (
	MarketSpot             Market = 1
	MarketPerpetualFutures Market = 2
	MarketDeliveryFutures  Market = 3
)

func (m Market) String() string {
	switch m {
	case MarketSpot:
		return "spot"
	case MarketPerpetualFutures:
		return "perpetual_futures"
	case MarketDeliveryFutures:
		return "delivery_futures"
	default:
		return "unknown"
	}
}

type PortfolioStatus int16

const (
	PortfolioStatusActive   PortfolioStatus = 1
	PortfolioStatusArchived PortfolioStatus = 2
)

type VenueStatus int16

const (
	VenueStatusActive   VenueStatus = 1
	VenueStatusDisabled VenueStatus = 2
	VenueStatusRevoked  VenueStatus = 3
	VenueStatusArchived VenueStatus = 4
)

type MarginMode int16

const (
	MarginModeNone     MarginMode = 0
	MarginModeCross    MarginMode = 1
	MarginModeIsolated MarginMode = 2
)

type PositionMode int16

const (
	PositionModeNone   PositionMode = 0
	PositionModeOneWay PositionMode = 1
	PositionModeHedge  PositionMode = 2
)

var ErrInvalidVenueModes = errors.New("invalid venue margin/position modes for market")

type Venue struct {
	VenueID               int64
	UserID                int64
	PortfolioID           *int64
	Exchange              Exchange
	Market                Market
	Environment           Environment
	Status                VenueStatus
	DisplayName           string
	Description           string
	APIKey                string
	CredentialInfo        string
	CredentialKeyVersion  string
	CredentialFingerprint string
	MarginMode            MarginMode
	PositionMode          PositionMode
	CreatedAt             time.Time
	UpdatedAt             time.Time
	LastUsedAt            *time.Time
	ArchivedAt            *time.Time
	ArchivedReason        string
}

func (v Venue) ValidateMarketModes() error {
	switch v.Market {
	case MarketSpot:
		if v.MarginMode != MarginModeNone || v.PositionMode != PositionModeNone {
			return ErrInvalidVenueModes
		}
	case MarketPerpetualFutures:
		if (v.MarginMode != MarginModeCross && v.MarginMode != MarginModeIsolated) ||
			(v.PositionMode != PositionModeOneWay && v.PositionMode != PositionModeHedge) {
			return ErrInvalidVenueModes
		}
	}
	return nil
}

type VenueEvent struct {
	EventID     int64
	VenueID     int64
	PortfolioID *int64
	UserID      int64
	EventType   int16
	Reason      string
	DetailJSON  string
	CreatedAt   time.Time
}

type SessionVenue struct {
	SessionID             string
	VenueID               int64
	PortfolioID           int64
	UserID                int64
	Exchange              Exchange
	Market                Market
	Environment           Environment
	DisplayName           string
	APIKey                string
	CredentialFingerprint string
	MarginMode            MarginMode
	PositionMode          PositionMode
	VenueStatus           VenueStatus
	CapturedAt            time.Time
}

type VenueRouteMeta struct {
	PortfolioID           int64
	VenueID               int64
	UserID                int64
	Environment           Environment
	Exchange              Exchange
	Market                Market
	MarginMode            MarginMode
	PositionMode          PositionMode
	APIKey                string
	CredentialInfo        string
	CredentialFingerprint string
	DefaultFeeRate        float64
	SlippageBps           float64
}

type PreflightIssue struct {
	Code     string
	Message  string
	Exchange Exchange
	Market   Market
}

// SnapshotReason 表示快照写入的触发原因（存储为 SMALLINT）。
type SnapshotReason int16

const (
	SnapshotReasonInitialSeed            SnapshotReason = 0 // 账号创建初始化
	SnapshotReasonOrderFill              SnapshotReason = 1 // 成交后
	SnapshotReasonStrategyStart          SnapshotReason = 2 // 策略启动
	SnapshotReasonStrategyEnd            SnapshotReason = 3 // 策略结束
	SnapshotReasonReconciliationLocal    SnapshotReason = 4 // 对账：策略本地计算值
	SnapshotReasonReconciliationExchange SnapshotReason = 5 // 对账：交易所实际值
	SnapshotReasonPeriodicSample         SnapshotReason = 6 // 定时采样
	SnapshotReasonRestartRecovery        SnapshotReason = 7 // 实盘服务重启恢复
	SnapshotReasonIncomeApplied          SnapshotReason = 8 // 收益入账
)

// StrategySession represents a single strategy execution run (backtest or live).
type StrategySession struct {
	SessionID                    string
	PortfolioID                  int64
	UserID                       int64
	StrategyID                   int64
	Environment                  Environment
	Status                       string // pending, running, stopping, recoverable, finished, stopped, failed, stop_failed, preflight_failed
	Interval                     string // "1m", "5m", etc.
	StartTimeMs                  *int64 // 回测参数（实盘为 nil）
	EndTimeMs                    *int64
	BarsProcessed                int
	Error                        string
	ErrorCode                    string
	ErrorMessage                 string
	ErrorDetailJSON              string
	RuntimeID                    string // owning strategy-runtime; empty while not yet bound
	RuntimeSource                string // hosted / self_hosted; snapshot at session creation
	RuntimeName                  string // runtime name snapshot at session creation
	SessionType                  string // backtest / debugging / demo
	RuntimeVersion               string
	SessionName                  string
	LaunchOperationID            string // durable strategy launch identity
	TargetFacts                  []SessionTargetFact
	IndicatorFinalizationPending bool
	StartedAt                    time.Time
	CompletedAt                  *time.Time
	CreatedAt                    time.Time
}

const (
	StrategyLaunchStateApplying         = "applying"
	StrategyLaunchStateCommitted        = "committed"
	StrategyLaunchStateFailed           = "failed"
	StrategyLaunchStateRecoveryRequired = "recovery_required"
)

const (
	TargetAdmissionStateActive           = "active"
	TargetAdmissionStateRecoveryRequired = "recovery_required"
	TargetAdmissionStateReleased         = "released"
)

const (
	LeverageApplyStatusPending       = "pending"
	LeverageApplyStatusUnchanged     = "unchanged"
	LeverageApplyStatusConfirmed     = "confirmed"
	LeverageApplyStatusSetFailed     = "set_failed"
	LeverageApplyStatusConfirmFailed = "confirm_failed"
	LeverageApplyStatusUnknown       = "unknown"
)

const (
	LeverageRollbackStatusNotRequired = "not_required"
	LeverageRollbackStatusPending     = "pending"
	LeverageRollbackStatusRolledBack  = "rolled_back"
	LeverageRollbackStatusFailed      = "rollback_failed"
	LeverageRollbackStatusUnknown     = "unknown"
)

// StrategyLaunchOperation is the durable journal root for one strategy start.
// SessionID is metadata rather than a foreign key so failed launches survive
// even though no Session was created.
type StrategyLaunchOperation struct {
	OperationID            string
	ResumeSessionID        string
	UserID                 int64
	PortfolioID            int64
	StrategyID             int64
	SessionID              string
	Environment            Environment
	RuntimeID              string
	State                  string
	PrimaryErrorCode       string
	PrimaryErrorMessage    string
	PrimaryErrorDetailJSON string
	CreatedAt              time.Time
	UpdatedAt              time.Time
	CompletedAt            *time.Time
}

// LeverageApplyAttempt records the stable target order and every observed
// apply/confirm/rollback outcome without extending a transaction across the
// exchange calls themselves.
type LeverageApplyAttempt struct {
	OperationID          string
	Ordinal              int
	VenueID              int64
	Exchange             Exchange
	Environment          Environment
	Market               Market
	Symbol               string
	PreviousLeverage     *int32
	TargetLeverage       int32
	ConfirmedLeverage    *int32
	ApplyStatus          string
	ApplyErrorCode       string
	ApplyErrorMessage    string
	ApplyRetryable       bool
	RollbackStatus       string
	RollbackErrorCode    string
	RollbackErrorMessage string
	RollbackRetryable    bool
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// TargetAdmission is a holder for one exchange credential/symbol target. The
// cross-Venue identity deliberately excludes VenueID and all raw credentials.
type TargetAdmission struct {
	OperationID           string
	VenueID               int64
	Exchange              Exchange
	Environment           Environment
	CredentialFingerprint string
	Market                Market
	Symbol                string
	SessionID             string
	State                 string
	LeaseExpiresAt        *time.Time
	RecoveryErrorCode     string
	RecoveryErrorMessage  string
	AcquiredAt            time.Time
	UpdatedAt             time.Time
	ReleasedAt            *time.Time
}

// SessionTargetFact is the authoritative per-route execution configuration
// confirmed when a Session starts.
type SessionTargetFact struct {
	SessionID             string
	VenueID               int64
	Exchange              Exchange
	Environment           Environment
	Market                Market
	Symbol                string
	EffectiveLeverage     int32
	LeverageSource        string
	PreviousLeverage      *int32
	ConfirmedLeverage     int32
	RequiredMarginMode    string
	ConfirmedMarginMode   string
	RequiredPositionMode  string
	ConfirmedPositionMode string
	ConfirmedAt           time.Time
	CreatedAt             time.Time
}

const (
	SessionStatusPreflightFailed = "preflight_failed"
	SessionStatusStopFailed      = "stop_failed"
)

// SnapshotRow represents an portfolio snapshot row (for session detail queries).
type SnapshotRow struct {
	Time             time.Time
	PortfolioID      int64
	SnapshotReason   SnapshotReason
	TotalValue       float64
	WalletBalance    float64
	AvailableBalance float64
	FuturesJSON      string
	SpotJSON         string
	SessionID        string
	StrategyID       int64
}

// Portfolio represents a registered trading portfolio.
type Portfolio struct {
	PortfolioID    int64           `json:"portfolio_id"`
	UserID         int64           `json:"user_id"`
	Name           string          `json:"name"`
	Description    string          `json:"description"`
	Environment    Environment     `json:"environment"`
	Status         PortfolioStatus `json:"status"`
	APIKey         string          `json:"api_key,omitempty"`
	APISecret      string          `json:"api_secret,omitempty"`
	MarginMode     string          `json:"margin_mode"`
	PositionMode   string          `json:"position_mode"`
	SlippageBps    float64         `json:"slippage_bps"`
	DefaultFeeRate float64         `json:"default_fee_rate"`
	CreatedAt      time.Time       `json:"created_at"`
	// 当前钱包状态（存储在 portfolios 表）
	FuturesJSON      *FuturesWallet `json:"futures_json,omitempty"`
	SpotJSON         *SpotWallet    `json:"spot_json,omitempty"`
	TotalValue       float64        `json:"total_value"`
	WalletBalance    float64        `json:"wallet_balance"`
	AvailableBalance float64        `json:"available_balance"`
	StateUpdatedAt   *time.Time     `json:"state_updated_at,omitempty"`
}

type FuturesPosition struct {
	VenueID        int64   `json:"venue_id"`
	Symbol         string  `json:"symbol"`
	InitialBalance float64 `json:"initial_balance"`
	Leverage       float64 `json:"leverage"`
	FeeRate        float64 `json:"fee_rate"`
	MarkPrice      float64 `json:"mark_price"`
	// Live fields from exchange
	Qty              float64 `json:"qty,omitempty"`
	PositionQty      float64 `json:"position_qty,omitempty"`
	SignedQtyDecimal string  `json:"signed_qty_decimal,omitempty"`
	EntryPrice       float64 `json:"entry_price,omitempty"`
	UnrealizedPnl    float64 `json:"unrealized_pnl,omitempty"`
	PositionSide     string  `json:"position_side,omitempty"` // LONG / SHORT / BOTH
	// Phase A: Binance-standard position fields (additive, optional on non-exchange paths)
	MarginType             string   `json:"margin_type,omitempty"` // cross / isolated
	MarginMode             string   `json:"margin_mode,omitempty"` // canonical alias of margin_type
	Notional               float64  `json:"notional,omitempty"`
	InitialMargin          float64  `json:"initial_margin,omitempty"`
	PositionInitialMargin  float64  `json:"position_initial_margin,omitempty"`
	OpenOrderInitialMargin float64  `json:"open_order_initial_margin,omitempty"`
	MaintMargin            float64  `json:"maint_margin,omitempty"`
	IsolatedWallet         float64  `json:"isolated_wallet,omitempty"`
	IsolatedMarginBasis    *float64 `json:"isolated_margin_basis,omitempty"`
	LiquidationPrice       float64  `json:"liquidation_price,omitempty"`
	BreakEvenPrice         float64  `json:"break_even_price,omitempty"`
}

type FuturesRiskBracket struct {
	Bracket          int32   `json:"bracket"`
	NotionalFloor    float64 `json:"notional_floor"`
	NotionalCap      float64 `json:"notional_cap"`
	InitialLeverage  float64 `json:"initial_leverage"`
	MaintMarginRatio float64 `json:"maint_margin_ratio"`
	Cumulative       float64 `json:"cumulative"`
}

type FuturesRiskMetadata struct {
	Symbol               string               `json:"symbol"`
	ConfiguredLeverage   float64              `json:"configured_leverage,omitempty"`
	ConfiguredMarginMode string               `json:"configured_margin_mode,omitempty"`
	PricePrecision       int32                `json:"price_precision,omitempty"`
	QuantityPrecision    int32                `json:"quantity_precision,omitempty"`
	TickSize             float64              `json:"tick_size,omitempty"`
	StepSize             float64              `json:"step_size,omitempty"`
	Brackets             []FuturesRiskBracket `json:"brackets,omitempty"`
}

type FuturesOrderCheckpoint struct {
	OrderID            string `json:"order_id"`
	ExecutedQtyDecimal string `json:"executed_qty_decimal"`
	Terminal           bool   `json:"terminal"`
}

type FuturesWallet struct {
	MarginMode     string            `json:"margin_mode"`
	PositionMode   string            `json:"position_mode"`
	InitialBalance float64           `json:"initial_balance"`
	DepositSum     float64           `json:"deposit_sum"`
	WithdrawalSum  float64           `json:"withdrawal_sum"`
	Positions      []FuturesPosition `json:"positions"`
	// Live computed fields
	WalletBalance      float64 `json:"wallet_balance,omitempty"`
	AvailableBalance   float64 `json:"available_balance,omitempty"`
	TotalUnrealizedPnl float64 `json:"total_unrealized_pnl,omitempty"`
	UnrealizedPnl      float64 `json:"unrealized_pnl,omitempty"`
	MarginBalance      float64 `json:"margin_balance,omitempty"`
	// Phase A: Binance-standard portfolio-level fields (additive)
	TotalMarginBalance          float64                  `json:"total_margin_balance,omitempty"`
	TotalPositionInitialMargin  float64                  `json:"total_position_initial_margin,omitempty"`
	TotalOpenOrderInitialMargin float64                  `json:"total_open_order_initial_margin,omitempty"`
	TotalMaintMargin            float64                  `json:"total_maint_margin,omitempty"`
	TotalCrossWalletBalance     float64                  `json:"total_cross_wallet_balance"`
	TotalCrossUnPnl             float64                  `json:"total_cross_un_pnl,omitempty"`
	RiskMetadata                []FuturesRiskMetadata    `json:"risk_metadata,omitempty"`
	MultiAssetsMode             bool                     `json:"multi_assets_mode,omitempty"`
	PortfolioMargin             bool                     `json:"portfolio_margin,omitempty"`
	DisplayWalletBalanceUsd     float64                  `json:"display_wallet_balance_usd,omitempty"`
	DisplayMarginBalanceUsd     float64                  `json:"display_margin_balance_usd,omitempty"`
	DisplayUnrealizedPnlUsd     float64                  `json:"display_unrealized_pnl_usd,omitempty"`
	LastAppliedIncomeEntryID    int64                    `json:"last_applied_income_entry_id,omitempty"`
	OrderCheckpoints            []FuturesOrderCheckpoint `json:"order_checkpoints,omitempty"`
}

type SpotAsset struct {
	Asset                string  `json:"asset"`
	FreeDecimal          string  `json:"free_decimal"`
	LockedDecimal        string  `json:"locked_decimal"`
	AvgEntryPriceDecimal string  `json:"avg_entry_price_decimal,omitempty"`
	PriceDecimal         *string `json:"price_decimal,omitempty"`
}

type SpotWallet struct {
	Assets []SpotAsset `json:"assets"`
}

type SnapshotMetadata struct {
	UpdatedAt    time.Time      `json:"updated_at"`
	UpdateSource SnapshotReason `json:"update_source"`
	Version      uint64         `json:"version"`
}

type PortfolioSnapshot struct {
	PortfolioID int64            `json:"portfolio_id"`
	Exchange    string           `json:"exchange"`
	Environment string           `json:"environment"`
	Futures     FuturesWallet    `json:"futures"`
	Spot        SpotWallet       `json:"spot"`
	Metadata    SnapshotMetadata `json:"metadata"`
}

// Strategy represents an immutable strategy entity (only archivable, never modifiable).
type Strategy struct {
	StrategyID     int64
	UserID         int64
	Name           string
	Version        string
	Description    string
	Code           string
	Archived       bool
	CreatedAt      time.Time
	RuntimeVersion string
	RuntimeProfile string
}

type User struct {
	ID           int64
	Username     string
	PasswordHash string
	CreatedAt    time.Time
	PlanCode     string
}

// PortfolioStrategy represents a strategy mounted to an portfolio.
type PortfolioStrategy struct {
	PortfolioID int64
	StrategyID  int64
	Active      bool
	MountedAt   time.Time
	Strategy    Strategy
}

// OnlinePortfolioInfo is the unified portfolio state returned to strategy-service.
// For backtest: sourced from DB (strategy_push updates).
// For demo/live: sourced from exchange venues.
type OnlinePortfolioInfo struct {
	PortfolioID      int64         `json:"portfolio_id"`
	Environment      Environment   `json:"environment"`
	Futures          FuturesWallet `json:"futures"`
	Spot             SpotWallet    `json:"spot"`
	TotalValue       float64       `json:"total_value"`
	WalletBalance    float64       `json:"wallet_balance"`
	AvailableBalance float64       `json:"available_balance"`
	UpdatedAt        time.Time     `json:"updated_at"`
}

// ReconciliationRunType distinguishes when a compare was triggered.
//
//   - checkpoint: StrategyStart / StrategyEnd / RestartRecovery
//   - event: OrderFill
//   - sampled: PeriodicSample (K-line-driven periodic trigger)
type ReconciliationRunType string

const (
	ReconciliationRunCheckpoint ReconciliationRunType = "checkpoint"
	ReconciliationRunEvent      ReconciliationRunType = "event"
	ReconciliationRunSampled    ReconciliationRunType = "sampled"
)

// FieldDiffSeverity classifies how a field diff affects pass/fail.
//
//   - hard: any breach → hard_pass = false
//   - soft: any breach → soft_pass = false (does not affect hard_pass)
//   - advisory: observed and recorded; does NOT affect hard_pass or soft_pass
type FieldDiffSeverity string

const (
	FieldDiffHard     FieldDiffSeverity = "hard"
	FieldDiffSoft     FieldDiffSeverity = "soft"
	FieldDiffAdvisory FieldDiffSeverity = "advisory"
)

// FieldDiff is one field's compare outcome between local and exchange snapshots.
// Written into reconciliation_runs.field_diffs or .advisory_diffs as a JSON array.
type FieldDiff struct {
	Field     string            `json:"field"`               // dot-path, e.g. "futures.wallet_balance" or "futures.positions[BTCUSDT].entry_price"
	Severity  FieldDiffSeverity `json:"severity"`            // hard / soft / advisory
	Exchange  float64           `json:"exchange"`            // exchange authoritative value
	Local     float64           `json:"local"`               // strategy-computed value
	DiffAbs   float64           `json:"diff_abs"`            // |exchange - local|
	DiffRatio float64           `json:"diff_ratio"`          // DiffAbs / |exchange| (0 if exchange is 0)
	Threshold map[string]any    `json:"threshold,omitempty"` // description of the threshold used (abs, ratio, tick multiple, etc.)
	Passed    bool              `json:"passed"`              // true = within threshold
}

// VenueWalletSnapshot is the canonical wallet state for one bound venue.
// Reconciliation compares these first, then compares the merged portfolio view.
type VenueWalletSnapshot struct {
	VenueID     int64               `json:"venue_id"`
	Exchange    Exchange            `json:"exchange"`
	Environment Environment         `json:"environment"`
	Market      Market              `json:"market"`
	Snapshot    OnlinePortfolioInfo `json:"snapshot"`
}

// VenueReconciliationDiff is one venue-level compare result.
// Written into reconciliation_runs.venue_diffs_json.
type VenueReconciliationDiff struct {
	VenueID          int64               `json:"venue_id"`
	Exchange         Exchange            `json:"exchange"`
	Environment      Environment         `json:"environment"`
	Market           Market              `json:"market"`
	ExchangeSnapshot OnlinePortfolioInfo `json:"exchange_snapshot"`
	LocalSnapshot    OnlinePortfolioInfo `json:"local_snapshot"`
	FieldDiffs       []FieldDiff         `json:"field_diffs"`
	AdvisoryDiffs    []FieldDiff         `json:"advisory_diffs"`
	HardPass         bool                `json:"hard_pass"`
	SoftPass         bool                `json:"soft_pass"`
}

// ReconciliationRun is one compare execution — Phase C shadow-compare record.
// Written by core-service's reconciliation goroutine (never by main flow).
type ReconciliationRun struct {
	Time               time.Time
	RunID              string
	PortfolioID        int64
	UserID             int64
	SessionID          string // empty when not triggered by a session
	StrategyID         int64  // 0 when not triggered by a strategy
	Environment        Environment
	SnapshotReason     SnapshotReason
	RunType            ReconciliationRunType
	ExchangeSnapshot   OnlinePortfolioInfo // canonical
	LocalSnapshot      OnlinePortfolioInfo // canonical
	VenueDiffs         []VenueReconciliationDiff
	FieldDiffs         []FieldDiff // Hard + Soft tier diffs only
	AdvisoryDiffs      []FieldDiff // Advisory tier (not gated)
	HardPass           bool
	SoftPass           bool
	RepairSource       string
	RepairStatus       string
	RepairedIdentities []SpotRepairIdentity
}

type SpotRepairIdentity struct {
	VenueID         int64    `json:"venue_id"`
	Exchange        Exchange `json:"exchange"`
	Market          Market   `json:"market"`
	Symbol          string   `json:"symbol"`
	ExchangeOrderID string   `json:"exchange_order_id"`
	ExchangeTradeID string   `json:"exchange_trade_id,omitempty"`
}

// RunTypeFromReason derives the ReconciliationRunType from a SnapshotReason.
// Unknown / backtest-only reasons return an empty RunType; the compare goroutine
// should skip them.
func RunTypeFromReason(reason SnapshotReason) ReconciliationRunType {
	switch reason {
	case SnapshotReasonOrderFill:
		return ReconciliationRunEvent
	case SnapshotReasonStrategyStart,
		SnapshotReasonStrategyEnd,
		SnapshotReasonRestartRecovery:
		return ReconciliationRunCheckpoint
	case SnapshotReasonPeriodicSample:
		return ReconciliationRunSampled
	default:
		// InitialSeed / ReconciliationLocal / ReconciliationExchange do not
		// themselves trigger a compare run.
		return ""
	}
}

// Phase D2 (2026-05-06): the market-data control-plane domain types
// (StreamKey / MarketDataStream / MarketDataRequest / MarketDataLease /
// MarketDataHistoryRequest plus StreamDesiredState / StreamActualState /
// MarketDataRequestStatus / MarketDataRequestScope /
// MarketDataHistoryRequestStatus enum families) moved to
// `control-panel-service/internal/domain/marketdata.go` along with the
// proto / repository / service. core-service no longer references
// any of them.
