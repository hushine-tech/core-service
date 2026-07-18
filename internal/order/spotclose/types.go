package spotclose

import (
	"context"
	"errors"
	"time"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

const (
	StatusPlanning      = "planning"
	StatusPlanned       = "planned"
	StatusSending       = "sending"
	StatusSubmitted     = "submitted"
	StatusRecovering    = "recovery_pending"
	StatusTerminal      = "terminal"
	StatusFailed        = "failed"
	StatusUnattempted   = "unattempted"
	StatusAlreadyClosed = "already_closed"

	ResultStopped    = "stopped"
	ResultStopFailed = "stop_failed"
)

const (
	CodeOperationConflict     = "SPOT_CLOSE_OPERATION_CONFLICT"
	CodeLeaseConflict         = "SPOT_CLOSE_RECOVERY_PENDING"
	CodeLeaseReleaseFailed    = "SPOT_CLOSE_LEASE_RELEASE_FAILED"
	CodeLockedBalance         = "SPOT_CLOSE_LOCKED_BALANCE"
	CodeOpenOrder             = "SPOT_CLOSE_OPEN_ORDER"
	CodeDust                  = "SPOT_CLOSE_DUST"
	CodeFactsUnavailable      = "SPOT_CLOSE_FACTS_UNAVAILABLE"
	CodeTargetUndeclared      = "SPOT_CLOSE_TARGET_UNDECLARED"
	CodeRouteMismatch         = "SPOT_CLOSE_ROUTE_MISMATCH"
	CodeExecutionFailed       = "SPOT_CLOSE_EXECUTION_FAILED"
	CodeTerminalMismatch      = "SPOT_CLOSE_TERMINAL_MISMATCH"
	CodeResidualBalance       = "SPOT_CLOSE_RESIDUAL_BALANCE"
	CodeReconciliationPersist = "SPOT_CLOSE_RECONCILIATION_PERSIST_FAILED"
)

var (
	ErrOperationNotFound  = errors.New("Spot close operation not found")
	ErrLeaseConflict      = errors.New(CodeLeaseConflict)
	ErrOperationConflict  = errors.New(CodeOperationConflict)
	ErrTargetNotClaimable = errors.New("Spot close target is already claimed")
)

type Target struct {
	VenueID  int64
	Exchange domain.Exchange
	Market   domain.Market
	Symbol   string
}

type Request struct {
	UserID      int64
	PortfolioID int64
	StrategyID  int64
	SessionID   string
	OperationID string
	Targets     []Target
}

type ResolvedTarget struct {
	Target             Target
	Environment        domain.Environment
	Credential         adapter.ParsedCredential
	SpotRiskSnapshotID string
}

type TargetResolver interface {
	ResolveSpotCloseTarget(context.Context, Request, Target) (ResolvedTarget, error)
}

type MetadataReader interface {
	ReadSpotSymbolRulesSnapshot(context.Context, adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error)
}

type AccountReader interface {
	ReadPortfolioSnapshot(context.Context, adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error)
}

type FactsReader interface {
	ReadSpotRiskFacts(context.Context, orderrisk.ReviewRequest) (orderrisk.SpotRiskFacts, error)
}

type OrderPlacer interface {
	PlaceOrder(context.Context, *orderv1.PlaceOrderRequest) (*orderv1.PlaceOrderResponse, error)
}

type TerminalOrderWaiter interface {
	WaitTerminal(context.Context, adapter.Route, string, string) (adapter.OrderState, error)
}

type AttemptResolver interface {
	ResolveOrderAttempt(context.Context, *orderv1.ResolveOrderAttemptRequest) (*orderv1.ResolveOrderAttemptResponse, error)
}

type SpotCloseReconciliationRequest struct {
	Owner       Owner
	Request     Request
	Route       ResolvedTarget
	FailureCode string
	TriggeredAt time.Time
}

type SpotCloseReconciliationResult struct {
	Status      string
	FailureCode string
}

type Reconciler interface {
	BeginSpotCloseRun(context.Context, SpotCloseReconciliationRequest) (string, error)
	CompleteSpotCloseRun(context.Context, string, SpotCloseReconciliationResult) error
}

type Owner struct {
	SessionID   string
	OperationID string
}

type LeaseKey struct {
	VenueID   int64
	Exchange  domain.Exchange
	Market    domain.Market
	BaseAsset string
}

type Lease struct {
	Key        LeaseKey
	Owner      Owner
	Generation int64
	ExpiresAt  time.Time
	State      string
}

type TargetPlan struct {
	Target            Target
	BaseAsset         string
	PlannedQtyDecimal string
	Status            string
	Code              string
	Message           string
	IntentID          string
	ClientOrderID     string
	AttemptID         string
	OrderID           string
	ExchangeOrderID   string
	LeaseGeneration   int64
}

type Operation struct {
	Owner                  Owner
	UserID                 int64
	PortfolioID            int64
	StrategyID             int64
	RequestHash            string
	Phase                  string
	Status                 string
	Targets                []TargetPlan
	FailureCode            string
	ReconciliationRunID    string
	ReconciliationRequired bool
	FinalResult            *Result
}

type Submission struct {
	AttemptID       string
	OrderID         string
	ExchangeOrderID string
	Status          string
}

type TargetResult struct {
	Target            Target
	BaseAsset         string
	PlannedQtyDecimal string
	OrderID           string
	Status            string
	Code              string
	Message           string
}

type Result struct {
	Status                 string
	Code                   string
	Results                []TargetResult
	FinalSnapshots         []*portfoliov1.VenueSnapshot
	ReconciliationRunID    string
	ReconciliationRequired bool
	OperationID            string
}

type OperationStore interface {
	CreateOrLoadOperation(context.Context, Operation) (Operation, bool, error)
	AcquireLeases(context.Context, Owner, []LeaseKey, time.Time) ([]Lease, error)
	PersistPlan(context.Context, Owner, []TargetPlan) error
	ClaimTarget(context.Context, Owner, LeaseKey) (TargetPlan, error)
	ResetTargetForRetry(context.Context, Owner, Lease) error
	RecordSubmission(context.Context, Owner, LeaseKey, Submission) error
	RecordTargetResult(context.Context, Owner, TargetResult) error
	CompleteOperation(context.Context, Owner, Result) error
	ReleaseLeases(context.Context, Owner, []Lease) error
	BlockLeases(context.Context, Owner, []Lease, string) error
}

type AdmissionRequest struct {
	VenueID  int64
	Exchange domain.Exchange
	Market   domain.Market
	Symbol   string
	Owner    *AdmissionOwner
}

type AdmissionGuard interface {
	ReviewSpotOrderAdmission(context.Context, AdmissionRequest) error
}

type AdmissionOwner struct {
	Owner         Owner
	BaseAsset     string
	Generation    int64
	IntentID      string
	ClientOrderID string
}

type admissionOwnerContextKey struct{}

func WithAdmissionOwner(ctx context.Context, owner AdmissionOwner) context.Context {
	return context.WithValue(ctx, admissionOwnerContextKey{}, owner)
}

func AdmissionOwnerFromContext(ctx context.Context) (AdmissionOwner, bool) {
	if ctx == nil {
		return AdmissionOwner{}, false
	}
	owner, ok := ctx.Value(admissionOwnerContextKey{}).(AdmissionOwner)
	return owner, ok
}

type Dependencies struct {
	Resolver          TargetResolver
	Metadata          MetadataReader
	Account           AccountReader
	Facts             FactsReader
	Store             OperationStore
	Placer            OrderPlacer
	Waiter            TerminalOrderWaiter
	AttemptResolver   AttemptResolver
	Reconciler        Reconciler
	Now               func() time.Time
	LeaseTTL          time.Duration
	AfterLeaseAcquire func()
}

type CloseError struct {
	Code    string
	Message string
}

func (e *CloseError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}
