package reconciliation

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type SpotRepairSource string

const (
	SpotRepairSourceUserStreamReconnect SpotRepairSource = "user_stream_reconnect"
	SpotRepairSourceOrderEvent          SpotRepairSource = "order_event"
	SpotRepairSourcePeriodic            SpotRepairSource = "periodic"
	SpotRepairSourceAcceptedTimeout     SpotRepairSource = "accepted_timeout"
	SpotRepairSourceStopClose           SpotRepairSource = "stop_close"

	SpotRepairStatusSucceeded = "succeeded"
	SpotRepairStatusFailed    = "failed"
)

type SpotRepairRequest struct {
	RunID        string
	PortfolioID  int64
	VenueID      int64
	UserID       int64
	SessionID    string
	StrategyID   int64
	Exchange     domain.Exchange
	Environment  domain.Environment
	Market       domain.Market
	RepairSource SpotRepairSource
	TriggeredAt  time.Time
}

type SpotRepairResult struct {
	RunID              string
	RepairSource       SpotRepairSource
	RepairStatus       string
	HardPass           bool
	SoftPass           bool
	RepairedIdentities []domain.SpotRepairIdentity
}

type SpotRepairCommit struct {
	Request            SpotRepairRequest
	Local              domain.OnlinePortfolioInfo
	Authoritative      domain.OnlinePortfolioInfo
	ObservedDiff       CompareResult
	RepairedIdentities []domain.SpotRepairIdentity
}

type SpotRepairFailure struct {
	Request      SpotRepairRequest
	RepairSource SpotRepairSource
	Cause        string
	SessionError string
}

type SpotLifecycleRepairer interface {
	RecoverSpotRoute(ctx context.Context, req SpotRepairRequest) ([]domain.SpotRepairIdentity, error)
}

type SpotAuthoritativeReader interface {
	ReadSpotAccount(ctx context.Context, req SpotRepairRequest) (domain.OnlinePortfolioInfo, error)
}

type SpotRepairStore interface {
	FindSpotRepair(ctx context.Context, runID string) (SpotRepairResult, bool, error)
	ReadSpotRepairLocalState(ctx context.Context, req SpotRepairRequest) (domain.OnlinePortfolioInfo, error)
	ApplySpotRepair(ctx context.Context, commit SpotRepairCommit) (SpotRepairResult, error)
	FailSpotRepair(ctx context.Context, failure SpotRepairFailure) error
}

type SpotCoordinator struct {
	lifecycle  SpotLifecycleRepairer
	account    SpotAuthoritativeReader
	store      SpotRepairStore
	thresholds Thresholds
}

func NewSpotCoordinator(lifecycleRepairer SpotLifecycleRepairer, accountReader SpotAuthoritativeReader, store SpotRepairStore, thresholds Thresholds) *SpotCoordinator {
	return &SpotCoordinator{lifecycle: lifecycleRepairer, account: accountReader, store: store, thresholds: thresholds}
}

func (c *SpotCoordinator) Reconcile(ctx context.Context, req SpotRepairRequest) (SpotRepairResult, error) {
	if err := validateSpotRepairRequest(req); err != nil {
		return SpotRepairResult{}, err
	}
	if c == nil || c.lifecycle == nil || c.account == nil || c.store == nil {
		return SpotRepairResult{}, errors.New("Spot repair coordinator dependencies are unavailable")
	}
	existing, found, err := c.store.FindSpotRepair(ctx, req.RunID)
	if err != nil {
		return SpotRepairResult{}, fmt.Errorf("find Spot repair %s: %w", req.RunID, err)
	}
	if found {
		return existing, nil
	}

	identities, err := c.lifecycle.RecoverSpotRoute(ctx, req)
	if err != nil {
		return SpotRepairResult{}, c.fail(ctx, req, fmt.Errorf("repair Spot lifecycle: %w", err))
	}
	authoritative, err := c.account.ReadSpotAccount(ctx, req)
	if err != nil {
		return SpotRepairResult{}, c.fail(ctx, req, fmt.Errorf("reread authoritative Spot account: %w", err))
	}
	if err := validateAuthoritativeSpotSnapshot(req, authoritative); err != nil {
		return SpotRepairResult{}, c.fail(ctx, req, err)
	}
	local, err := c.store.ReadSpotRepairLocalState(ctx, req)
	if err != nil {
		return SpotRepairResult{}, c.fail(ctx, req, fmt.Errorf("read local Spot state: %w", err))
	}
	observed := Compare(local, authoritative, c.thresholds)
	result, err := c.store.ApplySpotRepair(ctx, SpotRepairCommit{
		Request: req, Local: local, Authoritative: authoritative,
		ObservedDiff: observed, RepairedIdentities: append([]domain.SpotRepairIdentity(nil), identities...),
	})
	if err != nil {
		return SpotRepairResult{}, c.fail(ctx, req, fmt.Errorf("persist authoritative Spot repair: %w", err))
	}
	return result, nil
}

func (c *SpotCoordinator) fail(ctx context.Context, req SpotRepairRequest, cause error) error {
	failure := SpotRepairFailure{
		Request: req, RepairSource: req.RepairSource, Cause: cause.Error(),
		SessionError: "SPOT_RECONCILIATION_FAILED:" + req.RunID,
	}
	if err := c.store.FailSpotRepair(ctx, failure); err != nil {
		return fmt.Errorf("%w; persist Spot repair failure: %v", cause, err)
	}
	return cause
}

func validateSpotRepairRequest(req SpotRepairRequest) error {
	if strings.TrimSpace(req.RunID) == "" || req.PortfolioID <= 0 || req.VenueID <= 0 || req.UserID <= 0 {
		return errors.New("Spot repair run_id, portfolio_id, venue_id, and user_id are required")
	}
	if req.Exchange != domain.ExchangeBinance || req.Market != domain.MarketSpot {
		return errors.New("Spot repair requires a Binance Spot route")
	}
	if req.Environment != domain.EnvironmentDemo && req.Environment != domain.EnvironmentLive {
		return errors.New("Spot repair requires Demo or Live environment")
	}
	switch req.RepairSource {
	case SpotRepairSourceUserStreamReconnect, SpotRepairSourceOrderEvent, SpotRepairSourcePeriodic, SpotRepairSourceAcceptedTimeout, SpotRepairSourceStopClose:
	default:
		return fmt.Errorf("unsupported Spot repair source: %s", req.RepairSource)
	}
	return nil
}

func validateAuthoritativeSpotSnapshot(req SpotRepairRequest, snapshot domain.OnlinePortfolioInfo) error {
	if snapshot.PortfolioID != 0 && snapshot.PortfolioID != req.PortfolioID {
		return errors.New("authoritative Spot snapshot belongs to another Portfolio")
	}
	if len(snapshot.Spot.Assets) == 0 {
		return errors.New("authoritative Spot snapshot has no account assets")
	}
	seen := make(map[string]struct{}, len(snapshot.Spot.Assets))
	for _, asset := range snapshot.Spot.Assets {
		code := strings.ToUpper(strings.TrimSpace(asset.Asset))
		if code == "" {
			return errors.New("authoritative Spot snapshot contains an empty asset code")
		}
		if _, duplicate := seen[code]; duplicate {
			return fmt.Errorf("authoritative Spot snapshot contains duplicate asset %s", code)
		}
		seen[code] = struct{}{}
		if _, ok := spotDecimalRat(asset.FreeDecimal, asset.Free); !ok {
			return fmt.Errorf("authoritative Spot asset %s has invalid free balance", code)
		}
		if _, ok := spotDecimalRat(asset.LockedDecimal, asset.Locked); !ok {
			return fmt.Errorf("authoritative Spot asset %s has invalid locked balance", code)
		}
	}
	return nil
}
