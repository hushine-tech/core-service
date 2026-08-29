package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/notification"
	"github.com/hushine-tech/core-service/internal/repository"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	strategyStartCleanupTimeout    = 10 * time.Second
	leverageCodeAdmissionConflict  = "LEVERAGE_ADMISSION_CONFLICT"
	leverageCodeQueryFailed        = "LEVERAGE_QUERY_FAILED"
	leverageCodeSetFailed          = "LEVERAGE_SET_FAILED"
	leverageCodeConfirmFailed      = "LEVERAGE_CONFIRMATION_FAILED"
	leverageCodeRollbackFailed     = "LEVERAGE_ROLLBACK_FAILED"
	leverageCodeUnsupported        = "UNSUPPORTED_EXECUTION"
	leverageCodeLiveGuard          = "LIVE_EXECUTION_ROLLOUT_GUARDED"
	futuresPositionModeQueryFailed = "FUTURES_POSITION_MODE_QUERY_FAILED"
	futuresPositionModeMismatch    = "FUTURES_POSITION_MODE_MISMATCH"
	futuresMarginModeQueryFailed   = "FUTURES_MARGIN_MODE_QUERY_FAILED"
	futuresMarginModeMismatch      = "FUTURES_MARGIN_MODE_MISMATCH"
	futuresMixedMarginMode         = "MIXED_SESSION_MARGIN_MODE_UNSUPPORTED"
)

const (
	futuresModeStatusConfirmed  = "confirmed"
	futuresModeStatusMismatch   = "mismatch"
	futuresModeStatusReadFailed = "read_failed"
	futuresModeStatusSimulated  = "simulated"
)

type futuresModeRouteKey struct {
	exchange domain.Exchange
	market   domain.Market
}

type futuresModeRequirements struct {
	positionModeByRoute map[futuresModeRouteKey]string
}

type confirmedFuturesModes struct {
	PositionModeByVenue map[int64]string
	MarginModeByTarget  map[futuresModeTargetKey]string
}

type futuresModeTargetKey struct {
	VenueID int64
	Market  domain.Market
	Symbol  string
}

type strategyLeverageTarget struct {
	ordinal              int
	meta                 domain.VenueRouteMeta
	symbol               string
	target               int32
	source               string
	requiredMarginMode   string
	requiredPositionMode string
	modeReader           adapter.FuturesModeReader
	modeReq              adapter.FuturesModeRequest
	manager              adapter.FuturesLeverageManager
	exchangeReq          adapter.FuturesLeverageRequest
	previous             int32
	confirmed            int32
	applyStatus          string
	applyIssue           *portfoliov1.PreflightIssue
	changeRequired       bool
}

func (s *PortfolioGRPCService) CommitStrategySessionStart(
	ctx context.Context,
	req *portfoliov1.CommitStrategySessionStartRequest,
) (*portfoliov1.CommitStrategySessionStartResponse, error) {
	if req == nil || req.GetSession() == nil {
		return nil, status.Error(codes.InvalidArgument, "session is required")
	}
	sessionReq := req.GetSession()
	if strings.TrimSpace(req.GetLaunchOperationId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "launch_operation_id is required")
	}
	if err := requireUserID(sessionReq.GetUserId()); err != nil {
		return nil, err
	}
	if strings.TrimSpace(sessionReq.GetSessionId()) == "" || sessionReq.GetPortfolioId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "session_id and portfolio_id are required")
	}
	if sessionReq.GetStrategyId() == 0 && strings.TrimSpace(sessionReq.GetSessionType()) != sessionTypeDebugging {
		return nil, status.Error(codes.InvalidArgument, "strategy_id is required unless session_type=debugging")
	}
	if strings.TrimSpace(sessionReq.GetRuntimeId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "runtime_id is required")
	}
	if strings.ToLower(strings.TrimSpace(sessionReq.GetInitialStatus())) != "pending" {
		return nil, status.Error(codes.InvalidArgument, "initial_status must be pending for strategy start")
	}

	portfolio, err := s.repo.GetPortfolio(ctx, sessionReq.GetPortfolioId(), sessionReq.GetUserId())
	if err != nil {
		return nil, mapRepoErr(err)
	}
	environment := environmentFromPortfolio(portfolio)
	if portfolio.Status != 0 && portfolio.Status != domain.PortfolioStatusActive {
		return strategyStartIssueResponse(strategyIssue("PORTFOLIO_INACTIVE", "portfolio is not active", environment, 0, 0, "", false)), nil
	}
	if count, countErr := s.repo.CountActiveSessionsForPortfolio(ctx, portfolio.UserID, portfolio.PortfolioID); countErr != nil {
		return nil, mapRepoErr(countErr)
	} else if count > 0 {
		return strategyStartIssueResponse(strategyIssue("ACTIVE_SESSION_EXISTS", "portfolio already has an active session", environment, 0, 0, "", false)), nil
	}
	if environment == domain.EnvironmentLive {
		return strategyStartIssueResponse(strategyIssue(leverageCodeLiveGuard, "live strategy execution remains rollout guarded", environment, 0, 0, "", false)), nil
	}
	modeRequirements, modeShapeIssue, modeShapeErr := validateFuturesModeRequestShape(
		req.GetRequiredRoutes(), req.GetRequiredSymbols(), environment,
	)
	if modeShapeErr != nil {
		return nil, modeShapeErr
	}
	if modeShapeIssue != nil {
		return strategyStartIssueResponse(modeShapeIssue), nil
	}

	if issue, routeErr := s.validateStrategyStartRoutes(ctx, portfolio, req.GetRequiredRoutes()); routeErr != nil {
		return nil, mapRepoErr(routeErr)
	} else if issue != nil {
		return strategyStartIssueResponse(issue), nil
	}
	targets, issue, resolveErr := s.resolveStrategyLeverageTargets(ctx, portfolio, req.GetRequiredSymbols(), modeRequirements, true)
	if resolveErr != nil {
		return nil, mapRepoErr(resolveErr)
	}
	if issue != nil {
		return strategyStartIssueResponse(issue), nil
	}
	spotFacts, issue, spotErr := s.validateStrategySpotRiskFacts(
		ctx,
		portfolio,
		sessionReq.GetSessionId(),
		req.GetRequiredSymbols(),
		req.GetSpotRiskSnapshots(),
	)
	if spotErr != nil {
		return nil, mapRepoErr(spotErr)
	}
	if issue != nil {
		return strategyStartIssueResponse(issue), nil
	}

	now := time.Now().UTC()
	operationID := strings.TrimSpace(req.GetLaunchOperationId())
	session := strategyStartSession(sessionReq, portfolio, now)
	operation := domain.StrategyLaunchOperation{
		OperationID: operationID, ResumeSessionID: strings.TrimSpace(req.GetResumeSessionId()),
		UserID: portfolio.UserID, PortfolioID: portfolio.PortfolioID,
		StrategyID: session.StrategyID, SessionID: session.SessionID,
		Environment: environment, RuntimeID: session.RuntimeID,
		State: domain.StrategyLaunchStateApplying, CreatedAt: now, UpdatedAt: now,
	}
	admissions := make([]domain.TargetAdmission, 0, len(targets))
	if environment != domain.EnvironmentBacktest {
		for _, target := range targets {
			admissions = append(admissions, domain.TargetAdmission{
				OperationID: operationID, VenueID: target.meta.VenueID,
				Exchange: target.meta.Exchange, Environment: target.meta.Environment,
				CredentialFingerprint: target.meta.CredentialFingerprint,
				Market:                target.meta.Market, Symbol: target.symbol,
				State: domain.TargetAdmissionStateActive, AcquiredAt: now, UpdatedAt: now,
			})
		}
	}
	if err := s.repo.BeginStrategyLaunch(ctx, operation, admissions); err != nil {
		if errors.Is(err, repository.ErrConflict) {
			issue := strategyIssue(leverageCodeAdmissionConflict, "a strategy launch already owns one or more Futures targets", environment, 0, 0, "", true)
			return strategyStartIssueResponse(issue), nil
		}
		return nil, mapRepoErr(err)
	}

	if environment == domain.EnvironmentBacktest {
		confirmedModes := simulatedRequiredFuturesModes(targets)
		facts := make([]domain.SessionTargetLeverageFact, 0, len(targets))
		results := make([]*portfoliov1.FuturesLeverageTargetResult, 0, len(targets))
		for _, target := range targets {
			previous := target.target
			fact := strategyTargetFact(session.SessionID, target, previous, target.target, now)
			facts = append(facts, fact)
			results = append(results, strategyTargetResult(target, &previous, &previous, &previous, false, adapter.FuturesLeverageStatusUnchanged, "", "", false))
		}
		if err := s.repo.CommitStrategyLaunch(ctx, operationID, session, facts, spotFacts); err != nil {
			if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, nil, "STRATEGY_START_COMMIT_FAILED", "atomic Session start commit failed"); cleanupErr != nil {
				return nil, cleanupErr
			}
			return nil, mapRepoErr(err)
		}
		return strategyStartSuccessResponse(facts, results, targets, confirmedModes), nil
	}

	for index := range targets {
		if issue := s.prepareStrategyFuturesModeExchange(ctx, portfolio, &targets[index]); issue != nil {
			return s.failStrategyStart(ctx, operation, issue, nil, nil)
		}
	}
	confirmedModes, modeIssues := s.confirmRequiredFuturesModes(ctx, targets)
	if len(modeIssues) > 0 {
		return s.failStrategyStart(ctx, operation, modeIssues[0], nil, nil)
	}
	for index := range targets {
		if issue := s.prepareStrategyLeverageManager(&targets[index]); issue != nil {
			return s.failStrategyStart(ctx, operation, issue, nil, nil)
		}
	}

	facts := make([]domain.SessionTargetLeverageFact, 0, len(targets))
	results := make([]*portfoliov1.FuturesLeverageTargetResult, 0, len(targets))
	changed := make([]*strategyLeverageTarget, 0, len(targets))
	for index := range targets {
		target := &targets[index]
		current, getErr := target.manager.GetFuturesLeverage(ctx, target.exchangeReq)
		if getErr != nil || current.Leverage < 0 {
			issue := leverageTargetIssue(leverageCodeQueryFailed, target, getErr, "failed to read Futures leverage before session start")
			target.applyIssue = issue
			target.applyStatus = domain.LeverageApplyStatusUnknown
			if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, nil, nil, issue, domain.LeverageRollbackStatusNotRequired, nil); recordErr != nil {
				if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
					return nil, cleanupErr
				}
				return nil, mapRepoErr(recordErr)
			}
			results = append(results, strategyTargetResult(*target, nil, nil, nil, true, adapter.FuturesLeverageStatusUnknown, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()))
			return s.failStrategyStart(ctx, operation, issue, results, changed)
		}
		target.previous = current.Leverage
		target.changeRequired = current.Leverage != target.target
		if !target.changeRequired {
			confirmed, confirmErr := target.manager.GetFuturesLeverage(ctx, target.exchangeReq)
			if confirmErr != nil || confirmed.Leverage != target.target {
				issue := leverageTargetIssue(leverageCodeConfirmFailed, target, confirmErr, "Futures leverage confirmation did not match the target")
				target.applyIssue = issue
				target.applyStatus = domain.LeverageApplyStatusConfirmFailed
				currentValue := confirmed.Leverage
				if confirmErr != nil {
					currentValue = 0
				}
				if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, &target.previous, nil, issue, domain.LeverageRollbackStatusNotRequired, nil); recordErr != nil {
					if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
						return nil, cleanupErr
					}
					return nil, mapRepoErr(recordErr)
				}
				results = append(results, strategyTargetResult(*target, &target.previous, optionalPositiveInt32(currentValue), nil, false, adapter.FuturesLeverageStatusConfirmFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()))
				return s.failStrategyStart(ctx, operation, issue, results, changed)
			}
			target.confirmed = confirmed.Leverage
			target.applyStatus = domain.LeverageApplyStatusUnchanged
			if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, &target.previous, &target.confirmed, nil, domain.LeverageRollbackStatusNotRequired, nil); recordErr != nil {
				if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
					return nil, cleanupErr
				}
				return nil, mapRepoErr(recordErr)
			}
			fact := strategyTargetFact(session.SessionID, *target, target.previous, target.confirmed, now)
			facts = append(facts, fact)
			results = append(results, strategyTargetResult(*target, &target.previous, &target.confirmed, &target.confirmed, false, adapter.FuturesLeverageStatusUnchanged, "", "", false))
			continue
		}

		target.applyStatus = domain.LeverageApplyStatusPending
		if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, optionalPositiveInt32(target.previous), nil, nil, domain.LeverageRollbackStatusPending, nil); recordErr != nil {
			if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
				return nil, cleanupErr
			}
			return nil, mapRepoErr(recordErr)
		}
		// Once the rollback obligation is durable, treat the POST as ambiguous
		// until a later read proves otherwise. Even a returned POST error may
		// follow an exchange-side mutation, so include this target in rollback.
		changed = append(changed, target)

		if _, setErr := target.manager.SetFuturesLeverage(ctx, target.exchangeReq); setErr != nil {
			issue := leverageTargetIssue(leverageCodeSetFailed, target, setErr, "failed to set Futures leverage before session start")
			target.applyIssue = issue
			target.applyStatus = domain.LeverageApplyStatusSetFailed
			if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, optionalPositiveInt32(target.previous), nil, issue, domain.LeverageRollbackStatusPending, nil); recordErr != nil {
				if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
					return nil, cleanupErr
				}
				return nil, mapRepoErr(recordErr)
			}
			results = append(results, strategyTargetResult(*target, optionalPositiveInt32(target.previous), optionalPositiveInt32(target.previous), nil, true, adapter.FuturesLeverageStatusSetFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()))
			return s.failStrategyStart(ctx, operation, issue, results, changed)
		}
		confirmed, confirmErr := target.manager.GetFuturesLeverage(ctx, target.exchangeReq)
		if confirmErr != nil || confirmed.Leverage != target.target {
			issue := leverageTargetIssue(leverageCodeConfirmFailed, target, confirmErr, "Futures leverage confirmation did not match the target")
			target.applyIssue = issue
			target.applyStatus = domain.LeverageApplyStatusConfirmFailed
			currentValue := confirmed.Leverage
			if confirmErr != nil {
				currentValue = 0
			}
			if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, optionalPositiveInt32(target.previous), nil, issue, domain.LeverageRollbackStatusPending, nil); recordErr != nil {
				if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
					return nil, cleanupErr
				}
				return nil, mapRepoErr(recordErr)
			}
			results = append(results, strategyTargetResult(*target, optionalPositiveInt32(target.previous), optionalPositiveInt32(currentValue), nil, true, adapter.FuturesLeverageStatusConfirmFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()))
			return s.failStrategyStart(ctx, operation, issue, results, changed)
		}
		target.confirmed = confirmed.Leverage
		target.applyStatus = domain.LeverageApplyStatusConfirmed
		if recordErr := s.recordStrategyLeverageAttempt(ctx, operationID, target, optionalPositiveInt32(target.previous), &target.confirmed, nil, domain.LeverageRollbackStatusPending, nil); recordErr != nil {
			if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_JOURNAL_FAILED", "strategy leverage journal write failed"); cleanupErr != nil {
				return nil, cleanupErr
			}
			return nil, mapRepoErr(recordErr)
		}
		fact := strategyTargetFact(session.SessionID, *target, target.previous, target.confirmed, now)
		facts = append(facts, fact)
		results = append(results, strategyTargetResult(*target, optionalPositiveInt32(target.previous), &target.confirmed, &target.confirmed, true, adapter.FuturesLeverageStatusConfirmed, "", "", false))
	}

	if err := s.repo.CommitStrategyLaunch(ctx, operationID, session, facts, spotFacts); err != nil {
		if cleanupErr := s.cleanupStrategyStartInternalFailure(ctx, operation, changed, "STRATEGY_START_COMMIT_FAILED", "atomic Session start commit failed"); cleanupErr != nil {
			return nil, cleanupErr
		}
		return nil, mapRepoErr(err)
	}
	return strategyStartSuccessResponse(facts, results, targets, confirmedModes), nil
}

func validateFuturesModeRequestShape(
	routes []*portfoliov1.RequiredRoute,
	symbols []*portfoliov1.RequiredSymbol,
	environment domain.Environment,
) (futuresModeRequirements, *portfoliov1.PreflightIssue, error) {
	requirements := futuresModeRequirements{positionModeByRoute: make(map[futuresModeRouteKey]string)}
	requiredFuturesRoutes := make(map[futuresModeRouteKey]struct{})
	requestedMarginMode := ""
	for _, symbol := range symbols {
		if symbol == nil || !symbol.GetOrderTarget() {
			continue
		}
		market := domain.Market(symbol.GetMarket())
		if market != domain.MarketPerpetualFutures && market != domain.MarketDeliveryFutures {
			continue
		}
		exchangeValue := domain.Exchange(symbol.GetExchange())
		routeKey := futuresModeRouteKey{exchange: exchangeValue, market: market}
		requiredFuturesRoutes[routeKey] = struct{}{}
		marginMode := symbol.GetRequiredMarginMode()
		if !isCanonicalFuturesMarginMode(marginMode) {
			return requirements, nil, status.Error(codes.InvalidArgument, "Futures order targets require required_margin_mode=cross or isolated")
		}
		if requestedMarginMode == "" {
			requestedMarginMode = marginMode
		} else if marginMode != requestedMarginMode {
			issue := strategyIssue(
				futuresMixedMarginMode,
				"one Session cannot request mixed Futures margin modes",
				environment, exchangeValue, market,
				strings.ToUpper(strings.TrimSpace(symbol.GetSymbol())), false,
			)
			issue.RequiredValue = requestedMarginMode
			issue.ActualValue = marginMode
			return requirements, issue, nil
		}
	}
	for _, route := range routes {
		if route == nil {
			continue
		}
		key := futuresModeRouteKey{exchange: domain.Exchange(route.GetExchange()), market: domain.Market(route.GetMarket())}
		if key.market != domain.MarketPerpetualFutures && key.market != domain.MarketDeliveryFutures {
			continue
		}
		positionMode := route.GetRequiredPositionMode()
		if !isCanonicalFuturesPositionMode(positionMode) {
			return requirements, nil, status.Error(codes.InvalidArgument, "Futures routes require required_position_mode=one_way or hedge")
		}
		if existing := requirements.positionModeByRoute[key]; existing != "" && existing != positionMode {
			return requirements, nil, status.Error(codes.InvalidArgument, "duplicate Futures routes disagree on required_position_mode")
		}
		requirements.positionModeByRoute[key] = positionMode
	}
	for key := range requiredFuturesRoutes {
		if requirements.positionModeByRoute[key] == "" {
			return requirements, nil, status.Error(codes.InvalidArgument, "each Futures order target requires a matching required route with required_position_mode")
		}
	}
	return requirements, nil, nil
}

func isCanonicalFuturesMarginMode(value string) bool {
	return value == "cross" || value == "isolated"
}

func isCanonicalFuturesPositionMode(value string) bool {
	return value == "one_way" || value == "hedge"
}

func (s *PortfolioGRPCService) cleanupStrategyStartInternalFailure(
	ctx context.Context,
	operation domain.StrategyLaunchOperation,
	changed []*strategyLeverageTarget,
	failureCode string,
	failureMessage string,
) error {
	cleanupCtx, cancel := strategyStartCleanupContext(ctx)
	defer cancel()
	_, rollbackIssues := s.rollbackStrategyLeverageTargets(cleanupCtx, operation.OperationID, changed)
	releaseAdmissions := len(rollbackIssues) == 0
	operation.State = domain.StrategyLaunchStateFailed
	operation.PrimaryErrorCode = failureCode
	operation.PrimaryErrorMessage = failureMessage
	if !releaseAdmissions {
		operation.State = domain.StrategyLaunchStateRecoveryRequired
		operation.PrimaryErrorCode = leverageCodeRollbackFailed
		operation.PrimaryErrorMessage = "Futures leverage rollback could not be confirmed after Session commit failure"
	}
	operation.UpdatedAt = time.Now().UTC()
	if !releaseAdmissions {
		if err := s.persistStrategyLeverageRecovery(cleanupCtx, operation, rollbackIssues); err != nil {
			return mapRepoErr(err)
		}
		return nil
	}
	if err := s.repo.FailStrategyLaunch(cleanupCtx, operation.OperationID, operation, true); err != nil {
		return mapRepoErr(err)
	}
	return nil
}

func (s *PortfolioGRPCService) validateStrategyStartRoutes(ctx context.Context, portfolio domain.Portfolio, routes []*portfoliov1.RequiredRoute) (*portfoliov1.PreflightIssue, error) {
	seen := make(map[string]struct{}, len(routes))
	for _, required := range routes {
		exchangeValue, err := validateExchange(required.GetExchange())
		if err != nil {
			return strategyIssue("INVALID_EXCHANGE", "required route exchange is invalid", environmentFromPortfolio(portfolio), 0, 0, "", false), nil
		}
		market, err := validateMarket(required.GetMarket())
		if err != nil {
			return strategyIssue("INVALID_MARKET", "required route market is invalid", environmentFromPortfolio(portfolio), exchangeValue, 0, "", false), nil
		}
		key := fmt.Sprintf("%d:%d", exchangeValue, market)
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		meta, resolveErr := s.repo.ResolveVenueRouteMeta(ctx, portfolio.PortfolioID, exchangeValue, market)
		if resolveErr != nil {
			if errors.Is(resolveErr, repository.ErrNotFound) {
				return strategyIssue("VENUE_MISSING", "active venue is missing", environmentFromPortfolio(portfolio), exchangeValue, market, "", false), nil
			}
			return nil, resolveErr
		}
		if issue := validateResolvedStrategyRoute(portfolio, meta, exchangeValue, market); issue != nil {
			return issue, nil
		}
		if environmentFromPortfolio(portfolio) != domain.EnvironmentBacktest && strings.TrimSpace(meta.CredentialInfo) == "" {
			return strategyIssue("VENUE_CREDENTIAL_MISSING", "venue credential is missing", meta.Environment, exchangeValue, market, "", false), nil
		}
	}
	return nil, nil
}

func (s *PortfolioGRPCService) resolveStrategyLeverageTargets(
	ctx context.Context,
	portfolio domain.Portfolio,
	symbols []*portfoliov1.RequiredSymbol,
	modeRequirements futuresModeRequirements,
	requireCredentialIdentity bool,
) ([]strategyLeverageTarget, *portfoliov1.PreflightIssue, error) {
	targets := make([]strategyLeverageTarget, 0, len(symbols))
	seen := make(map[string]struct{}, len(symbols))
	for _, required := range symbols {
		exchangeValue, err := validateExchange(required.GetExchange())
		if err != nil {
			return nil, strategyIssue("INVALID_EXCHANGE", "required symbol exchange is invalid", environmentFromPortfolio(portfolio), 0, 0, strings.ToUpper(strings.TrimSpace(required.GetSymbol())), false), nil
		}
		market, err := validateMarket(required.GetMarket())
		if err != nil {
			return nil, strategyIssue("INVALID_MARKET", "required symbol market is invalid", environmentFromPortfolio(portfolio), exchangeValue, 0, strings.ToUpper(strings.TrimSpace(required.GetSymbol())), false), nil
		}
		symbol := strings.ToUpper(strings.TrimSpace(required.GetSymbol()))
		if symbol == "" {
			return nil, strategyIssue("INVALID_SYMBOL", "required symbol is empty", environmentFromPortfolio(portfolio), exchangeValue, market, "", false), nil
		}
		if required.GetOrderTarget() && exchangeValue == domain.ExchangeOKX {
			return nil, strategyIssue(leverageCodeUnsupported, "OKX strategy execution is unsupported", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
		}
		if market == domain.MarketSpot {
			if required.GetEffectiveLeverage() != 0 {
				return nil, strategyIssue("INVALID_LEVERAGE_TARGET", "Spot targets cannot carry leverage", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
			}
			continue
		}
		if !required.GetOrderTarget() && required.GetEffectiveLeverage() != 0 {
			return nil, strategyIssue("INVALID_LEVERAGE_TARGET", "non-order targets cannot carry leverage", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
		}
		if !required.GetOrderTarget() && required.GetEffectiveLeverage() == 0 {
			continue
		}
		if market != domain.MarketPerpetualFutures || exchangeValue != domain.ExchangeBinance {
			return nil, strategyIssue(leverageCodeUnsupported, "Futures execution route is unsupported", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
		}
		if required.GetEffectiveLeverage() == 0 || uint64(required.GetEffectiveLeverage()) > uint64(math.MaxInt32) {
			return nil, strategyIssue("INVALID_LEVERAGE", "Futures order target leverage must be a positive whole number", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
		}
		source := strings.TrimSpace(required.GetLeverageSource())
		switch source {
		case "order_target", "strategy_default", "platform_default":
		default:
			return nil, strategyIssue("INVALID_LEVERAGE_SOURCE", "Futures leverage source is invalid", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
		}
		key := fmt.Sprintf("%d:%d:%s", exchangeValue, market, symbol)
		if _, duplicate := seen[key]; duplicate {
			return nil, strategyIssue("DUPLICATE_LEVERAGE_TARGET", "Futures leverage target is duplicated", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
		}
		seen[key] = struct{}{}
		meta, resolveErr := s.repo.ResolveVenueRouteMeta(ctx, portfolio.PortfolioID, exchangeValue, market)
		if resolveErr != nil {
			if errors.Is(resolveErr, repository.ErrNotFound) {
				return nil, strategyIssue("VENUE_MISSING", "active venue is missing", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false), nil
			}
			return nil, nil, resolveErr
		}
		if routeIssue := validateResolvedStrategyRoute(portfolio, meta, exchangeValue, market); routeIssue != nil {
			routeIssue.Symbol = symbol
			return nil, routeIssue, nil
		}
		if environmentFromPortfolio(portfolio) != domain.EnvironmentBacktest {
			if strings.TrimSpace(meta.CredentialInfo) == "" {
				return nil, strategyIssue("VENUE_CREDENTIAL_MISSING", "venue credential is missing", meta.Environment, exchangeValue, market, symbol, false), nil
			}
			if requireCredentialIdentity && strings.TrimSpace(meta.CredentialFingerprint) == "" {
				return nil, strategyIssue("VENUE_CREDENTIAL_IDENTITY_MISSING", "venue credential identity is missing", meta.Environment, exchangeValue, market, symbol, false), nil
			}
		}
		targets = append(targets, strategyLeverageTarget{
			meta: meta, symbol: symbol, target: int32(required.GetEffectiveLeverage()), source: source,
			requiredMarginMode:   required.GetRequiredMarginMode(),
			requiredPositionMode: modeRequirements.positionModeByRoute[futuresModeRouteKey{exchange: exchangeValue, market: market}],
		})
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].meta.Exchange != targets[j].meta.Exchange {
			return targets[i].meta.Exchange < targets[j].meta.Exchange
		}
		if targets[i].meta.Market != targets[j].meta.Market {
			return targets[i].meta.Market < targets[j].meta.Market
		}
		if targets[i].symbol != targets[j].symbol {
			return targets[i].symbol < targets[j].symbol
		}
		return targets[i].meta.VenueID < targets[j].meta.VenueID
	})
	for index := range targets {
		targets[index].ordinal = index
	}
	return targets, nil, nil
}

func validateResolvedStrategyRoute(portfolio domain.Portfolio, meta domain.VenueRouteMeta, exchangeValue domain.Exchange, market domain.Market) *portfoliov1.PreflightIssue {
	environment := environmentFromPortfolio(portfolio)
	if meta.PortfolioID != portfolio.PortfolioID || meta.UserID != portfolio.UserID || meta.Exchange != exchangeValue || meta.Market != market {
		return strategyIssue("VENUE_ROUTE_MISMATCH", "resolved venue route does not match the authoritative Portfolio route", environment, exchangeValue, market, "", false)
	}
	if meta.Environment != environment {
		return strategyIssue("VENUE_ENVIRONMENT_MISMATCH", "venue environment does not match portfolio environment", environment, exchangeValue, market, "", false)
	}
	return nil
}

func (s *PortfolioGRPCService) prepareStrategyFuturesModeExchange(ctx context.Context, portfolio domain.Portfolio, target *strategyLeverageTarget) *portfoliov1.PreflightIssue {
	if s.registry == nil {
		return futuresModeIssue(futuresPositionModeQueryFailed, "Futures mode registry is not configured", target, "", target.requiredPositionMode, "", true, "adapter")
	}
	route := adapter.Route{VenueID: target.meta.VenueID, Exchange: target.meta.Exchange, Environment: target.meta.Environment, Market: target.meta.Market}
	validator, err := s.registry.CredentialValidator(route)
	if err != nil || validator == nil {
		return futuresModeIssue(futuresPositionModeQueryFailed, "Futures credential validator is unavailable", target, "", target.requiredPositionMode, "", retryableAdapterError(err), "adapter")
	}
	modeReader, err := s.registry.FuturesModeReader(route)
	if err != nil || modeReader == nil {
		return futuresModeIssue(futuresPositionModeQueryFailed, "Futures mode reader is unavailable", target, "", target.requiredPositionMode, "", retryableAdapterError(err), "adapter")
	}
	portfolioID := target.meta.PortfolioID
	venue := domain.Venue{
		VenueID: target.meta.VenueID, UserID: target.meta.UserID, PortfolioID: &portfolioID,
		Exchange: target.meta.Exchange, Market: target.meta.Market, Environment: target.meta.Environment,
		Status: domain.VenueStatusActive, APIKey: target.meta.APIKey,
		CredentialInfo: target.meta.CredentialInfo, CredentialFingerprint: target.meta.CredentialFingerprint,
		MarginMode: target.meta.MarginMode, PositionMode: target.meta.PositionMode,
	}
	parsed, err := s.parsedCredentialForVenue(ctx, venue, validator)
	if err != nil {
		return futuresModeIssue(futuresPositionModeQueryFailed, "Futures credential validation failed", target, "", target.requiredPositionMode, "", retryableAdapterError(err), "adapter")
	}
	target.modeReader = modeReader
	target.modeReq = adapter.FuturesModeRequest{
		VenueID: target.meta.VenueID, Exchange: target.meta.Exchange,
		Environment: target.meta.Environment, Market: target.meta.Market,
		Symbol: target.symbol, Credential: parsed,
	}
	target.exchangeReq = adapter.FuturesLeverageRequest{
		UserID: portfolio.UserID, PortfolioID: portfolio.PortfolioID, VenueID: target.meta.VenueID,
		Exchange: target.meta.Exchange, Environment: target.meta.Environment, Market: target.meta.Market,
		Symbol: target.symbol, Leverage: target.target, Credential: parsed,
	}
	return nil
}

func (s *PortfolioGRPCService) prepareStrategyLeverageManager(target *strategyLeverageTarget) *portfoliov1.PreflightIssue {
	if s.registry == nil {
		return strategyIssue(leverageCodeQueryFailed, "Futures leverage registry is not configured", target.meta.Environment, target.meta.Exchange, target.meta.Market, target.symbol, true)
	}
	route := adapter.Route{VenueID: target.meta.VenueID, Exchange: target.meta.Exchange, Environment: target.meta.Environment, Market: target.meta.Market}
	manager, err := s.registry.FuturesLeverageManager(route)
	if err != nil || manager == nil {
		return strategyIssue(leverageCodeUnsupported, "Futures leverage manager is unavailable", target.meta.Environment, target.meta.Exchange, target.meta.Market, target.symbol, retryableAdapterError(err))
	}
	target.manager = manager
	return nil
}

func (s *PortfolioGRPCService) prepareStrategyLeverageExchange(ctx context.Context, portfolio domain.Portfolio, target *strategyLeverageTarget) *portfoliov1.PreflightIssue {
	if s.registry == nil {
		return strategyIssue(leverageCodeQueryFailed, "Futures leverage registry is not configured", target.meta.Environment, target.meta.Exchange, target.meta.Market, target.symbol, true)
	}
	route := adapter.Route{VenueID: target.meta.VenueID, Exchange: target.meta.Exchange, Environment: target.meta.Environment, Market: target.meta.Market}
	validator, err := s.registry.CredentialValidator(route)
	if err != nil || validator == nil {
		return leverageTargetIssue(leverageCodeQueryFailed, target, err, "Futures credential validator is unavailable")
	}
	portfolioID := target.meta.PortfolioID
	venue := domain.Venue{
		VenueID: target.meta.VenueID, UserID: target.meta.UserID, PortfolioID: &portfolioID,
		Exchange: target.meta.Exchange, Market: target.meta.Market, Environment: target.meta.Environment,
		Status: domain.VenueStatusActive, APIKey: target.meta.APIKey,
		CredentialInfo: target.meta.CredentialInfo, CredentialFingerprint: target.meta.CredentialFingerprint,
		MarginMode: target.meta.MarginMode, PositionMode: target.meta.PositionMode,
	}
	parsed, err := s.parsedCredentialForVenue(ctx, venue, validator)
	if err != nil {
		return leverageTargetIssue(leverageCodeQueryFailed, target, err, "Futures credential validation failed")
	}
	if issue := s.prepareStrategyLeverageManager(target); issue != nil {
		return issue
	}
	target.exchangeReq = adapter.FuturesLeverageRequest{
		UserID: portfolio.UserID, PortfolioID: portfolio.PortfolioID, VenueID: target.meta.VenueID,
		Exchange: target.meta.Exchange, Environment: target.meta.Environment, Market: target.meta.Market,
		Symbol: target.symbol, Leverage: target.target, Credential: parsed,
	}
	return nil
}

func (s *PortfolioGRPCService) confirmRequiredFuturesModes(
	ctx context.Context,
	targets []strategyLeverageTarget,
) (confirmedFuturesModes, []*portfoliov1.PreflightIssue) {
	confirmed := confirmedFuturesModes{
		PositionModeByVenue: make(map[int64]string),
		MarginModeByTarget:  make(map[futuresModeTargetKey]string),
	}
	issues := make([]*portfoliov1.PreflightIssue, 0)
	queriedVenues := make(map[int64]struct{})
	for index := range targets {
		target := &targets[index]
		if _, queried := queriedVenues[target.meta.VenueID]; queried {
			continue
		}
		queriedVenues[target.meta.VenueID] = struct{}{}
		request := target.modeReq
		request.Symbol = ""
		actual, err := target.modeReader.GetFuturesPositionMode(ctx, request)
		if err != nil || !isCanonicalFuturesPositionMode(actual) {
			actualValue := ""
			if err == nil {
				actualValue = actual
			}
			issue := futuresModeIssue(futuresPositionModeQueryFailed, "failed to read Futures position mode", target, "", target.requiredPositionMode, actualValue, retryableAdapterError(err), "adapter")
			issues = append(issues, issue)
			continue
		}
		confirmed.PositionModeByVenue[target.meta.VenueID] = actual
		if actual != target.requiredPositionMode {
			issues = append(issues, futuresModeIssue(futuresPositionModeMismatch, "Futures position mode does not match the strategy requirement", target, "", target.requiredPositionMode, actual, false, "launch_coordinator"))
		}
	}
	queriedTargets := make(map[futuresModeTargetKey]struct{})
	for index := range targets {
		target := &targets[index]
		key := futuresModeTargetKey{VenueID: target.meta.VenueID, Market: target.meta.Market, Symbol: target.symbol}
		if _, queried := queriedTargets[key]; queried {
			continue
		}
		queriedTargets[key] = struct{}{}
		actual, err := target.modeReader.GetFuturesSymbolMarginMode(ctx, target.modeReq)
		if err != nil || !isCanonicalFuturesMarginMode(actual) {
			actualValue := ""
			if err == nil {
				actualValue = actual
			}
			issue := futuresModeIssue(futuresMarginModeQueryFailed, "failed to read Futures symbol margin mode", target, target.symbol, target.requiredMarginMode, actualValue, retryableAdapterError(err), "adapter")
			issues = append(issues, issue)
			continue
		}
		confirmed.MarginModeByTarget[key] = actual
		if actual != target.requiredMarginMode {
			issues = append(issues, futuresModeIssue(futuresMarginModeMismatch, "Futures symbol margin mode does not match the strategy requirement", target, target.symbol, target.requiredMarginMode, actual, false, "launch_coordinator"))
		}
	}
	return confirmed, issues
}

func simulatedRequiredFuturesModes(targets []strategyLeverageTarget) confirmedFuturesModes {
	confirmed := confirmedFuturesModes{
		PositionModeByVenue: make(map[int64]string),
		MarginModeByTarget:  make(map[futuresModeTargetKey]string),
	}
	for _, target := range targets {
		confirmed.PositionModeByVenue[target.meta.VenueID] = target.requiredPositionMode
		confirmed.MarginModeByTarget[futuresModeTargetKey{VenueID: target.meta.VenueID, Market: target.meta.Market, Symbol: target.symbol}] = target.requiredMarginMode
	}
	return confirmed
}

func futuresModeIssue(
	code, message string,
	target *strategyLeverageTarget,
	symbol, requiredValue, actualValue string,
	retryable bool,
	source string,
) *portfoliov1.PreflightIssue {
	issue := strategyIssue(code, message, target.meta.Environment, target.meta.Exchange, target.meta.Market, symbol, retryable)
	issue.VenueId = target.meta.VenueID
	issue.Source = source
	issue.RequiredValue = requiredValue
	issue.ActualValue = actualValue
	return issue
}

func futuresModePreviews(
	targets []strategyLeverageTarget,
	confirmed confirmedFuturesModes,
	issues []*portfoliov1.PreflightIssue,
	backtest bool,
) []*portfoliov1.FuturesModePreview {
	previews := make([]*portfoliov1.FuturesModePreview, 0, len(targets))
	for _, target := range targets {
		key := futuresModeTargetKey{VenueID: target.meta.VenueID, Market: target.meta.Market, Symbol: target.symbol}
		preview := &portfoliov1.FuturesModePreview{
			VenueId: target.meta.VenueID, Exchange: int32(target.meta.Exchange), Market: int32(target.meta.Market), Symbol: target.symbol,
			RequiredMarginMode: target.requiredMarginMode, CurrentMarginMode: confirmed.MarginModeByTarget[key],
			RequiredPositionMode: target.requiredPositionMode, CurrentPositionMode: confirmed.PositionModeByVenue[target.meta.VenueID],
			Status: futuresModeStatusConfirmed,
		}
		if backtest {
			preview.Status = futuresModeStatusSimulated
		}
		for _, issue := range issues {
			if issue.GetVenueId() != target.meta.VenueID || (issue.GetSymbol() != "" && issue.GetSymbol() != target.symbol) {
				continue
			}
			preview.ErrorCode = issue.GetCode()
			preview.ErrorMessage = issue.GetMessage()
			preview.Retryable = issue.GetRetryable()
			if strings.HasSuffix(issue.GetCode(), "QUERY_FAILED") {
				preview.Status = futuresModeStatusReadFailed
			} else {
				preview.Status = futuresModeStatusMismatch
			}
			break
		}
		previews = append(previews, preview)
	}
	return previews
}

func (s *PortfolioGRPCService) failStrategyStart(
	ctx context.Context,
	operation domain.StrategyLaunchOperation,
	primary *portfoliov1.PreflightIssue,
	results []*portfoliov1.FuturesLeverageTargetResult,
	changed []*strategyLeverageTarget,
) (*portfoliov1.CommitStrategySessionStartResponse, error) {
	cleanupCtx, cancel := strategyStartCleanupContext(ctx)
	defer cancel()
	rollbackResults, rollbackIssues := s.rollbackStrategyLeverageTargets(cleanupCtx, operation.OperationID, changed)
	results = append(results, rollbackResults...)
	issues := []*portfoliov1.PreflightIssue{primary}
	issues = append(issues, rollbackIssues...)
	rollbackFailed := len(rollbackIssues) > 0
	code := primary.GetCode()
	message := primary.GetMessage()
	state := domain.StrategyLaunchStateFailed
	releaseAdmissions := true
	if rollbackFailed {
		code = leverageCodeRollbackFailed
		message = "Futures leverage rollback could not be confirmed"
		state = domain.StrategyLaunchStateRecoveryRequired
		releaseAdmissions = false
	}
	operation.State = state
	operation.PrimaryErrorCode = code
	operation.PrimaryErrorMessage = message
	operation.UpdatedAt = time.Now().UTC()
	if rollbackFailed {
		if err := s.persistStrategyLeverageRecovery(cleanupCtx, operation, rollbackIssues); err != nil {
			return nil, mapRepoErr(err)
		}
	} else if err := s.repo.FailStrategyLaunch(cleanupCtx, operation.OperationID, operation, releaseAdmissions); err != nil {
		return nil, mapRepoErr(err)
	}
	return &portfoliov1.CommitStrategySessionStartResponse{
		Ok: false, Issues: issues, TargetResults: results,
		RollbackFailed: rollbackFailed, Code: code,
	}, nil
}

func strategyStartCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), strategyStartCleanupTimeout)
}

func (s *PortfolioGRPCService) rollbackStrategyLeverageTargets(ctx context.Context, operationID string, changed []*strategyLeverageTarget) ([]*portfoliov1.FuturesLeverageTargetResult, []*portfoliov1.PreflightIssue) {
	results := make([]*portfoliov1.FuturesLeverageTargetResult, 0, len(changed))
	issues := make([]*portfoliov1.PreflightIssue, 0)
	for index := len(changed) - 1; index >= 0; index-- {
		target := changed[index]
		rollbackReq := target.exchangeReq
		rollbackReq.Leverage = target.previous
		_, setErr := target.manager.SetFuturesLeverage(ctx, rollbackReq)
		readback, readErr := target.manager.GetFuturesLeverage(ctx, rollbackReq)
		rolledBack := readErr == nil && readback.Leverage == target.previous
		if rolledBack {
			if err := s.recordStrategyLeverageAttempt(ctx, operationID, target, optionalPositiveInt32(target.previous), optionalPositiveInt32(target.confirmed), target.applyIssue, domain.LeverageRollbackStatusRolledBack, nil); err != nil {
				issues = append(issues, strategyIssue(leverageCodeRollbackFailed, "failed to record confirmed leverage rollback", target.meta.Environment, target.meta.Exchange, target.meta.Market, target.symbol, true))
			}
			current := readback.Leverage
			results = append(results, strategyTargetResult(*target, &target.previous, &current, optionalPositiveInt32(target.confirmed), true, adapter.FuturesLeverageStatusRolledBack, "", "", false))
			continue
		}
		message := "Futures leverage rollback could not be confirmed"
		retryable := retryableAdapterError(setErr) || retryableAdapterError(readErr)
		issue := strategyIssue(leverageCodeRollbackFailed, message, target.meta.Environment, target.meta.Exchange, target.meta.Market, target.symbol, retryable)
		issues = append(issues, issue)
		if err := s.recordStrategyLeverageAttempt(ctx, operationID, target, optionalPositiveInt32(target.previous), optionalPositiveInt32(target.confirmed), target.applyIssue, domain.LeverageRollbackStatusFailed, issue); err != nil {
			// The recovery-required launch response remains authoritative even when
			// the journal update itself fails after the exchange became uncertain.
			issue.Message = "Futures leverage rollback and recovery journal update failed"
		}
		results = append(results, strategyTargetResult(*target, &target.previous, optionalPositiveInt32(readback.Leverage), optionalPositiveInt32(target.confirmed), true, adapter.FuturesLeverageStatusRollbackFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()))
	}
	return results, issues
}

func (s *PortfolioGRPCService) recordStrategyLeverageAttempt(
	ctx context.Context,
	operationID string,
	target *strategyLeverageTarget,
	previous, confirmed *int32,
	applyIssue *portfoliov1.PreflightIssue,
	rollbackStatus string,
	rollbackIssue *portfoliov1.PreflightIssue,
) error {
	attempt := domain.LeverageApplyAttempt{
		OperationID: operationID, Ordinal: target.ordinal, VenueID: target.meta.VenueID,
		Exchange: target.meta.Exchange, Environment: target.meta.Environment,
		Market: target.meta.Market, Symbol: target.symbol,
		PreviousLeverage: previous, TargetLeverage: target.target, ConfirmedLeverage: confirmed,
		ApplyStatus: target.applyStatus, RollbackStatus: rollbackStatus,
	}
	if applyIssue != nil {
		attempt.ApplyErrorCode = applyIssue.GetCode()
		attempt.ApplyErrorMessage = applyIssue.GetMessage()
		attempt.ApplyRetryable = applyIssue.GetRetryable()
	}
	if rollbackIssue != nil {
		attempt.RollbackErrorCode = rollbackIssue.GetCode()
		attempt.RollbackErrorMessage = rollbackIssue.GetMessage()
		attempt.RollbackRetryable = rollbackIssue.GetRetryable()
	}
	return s.repo.RecordLeverageAttempt(ctx, attempt)
}

func (s *PortfolioGRPCService) persistStrategyLeverageRecovery(ctx context.Context, operation domain.StrategyLaunchOperation, issues []*portfoliov1.PreflightIssue) error {
	symbolSet := make(map[string]struct{})
	for _, issue := range issues {
		if symbol := strings.ToUpper(strings.TrimSpace(issue.GetSymbol())); symbol != "" {
			symbolSet[symbol] = struct{}{}
		}
	}
	symbols := make([]string, 0, len(symbolSet))
	for symbol := range symbolSet {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	operationID := strings.TrimSpace(operation.OperationID)
	if err := s.repo.FailStrategyLaunchWithNotification(ctx, operationID, operation, domain.StrategyLeverageNotification{
		DedupeKey: operationID, OperationID: operationID,
		UserID: operation.UserID, PortfolioID: operation.PortfolioID,
		EventType:       notification.EventStrategyLeverageRollbackFailed,
		AffectedSymbols: symbols,
	}); err != nil {
		return err
	}
	if s.leverageOutbox != nil {
		_ = s.leverageOutbox.DrainOne(ctx, operationID)
	}
	return nil
}

func strategyStartSession(req *portfoliov1.SaveSessionRequest, portfolio domain.Portfolio, now time.Time) domain.StrategySession {
	environment := environmentFromPortfolio(portfolio)
	session := domain.StrategySession{
		SessionID: strings.TrimSpace(req.GetSessionId()), PortfolioID: portfolio.PortfolioID, UserID: portfolio.UserID,
		StrategyID: req.GetStrategyId(), Environment: environment, Status: "pending",
		Interval: strings.TrimSpace(req.GetInterval()), RuntimeID: strings.TrimSpace(req.GetRuntimeId()),
		RuntimeSource: strings.TrimSpace(req.GetRuntimeSource()), RuntimeName: strings.TrimSpace(req.GetRuntimeName()),
		SessionType:    normalizeServiceSessionType(environment, req.GetSessionType()),
		RuntimeVersion: normalizeServiceRuntimeVersion(req.GetRuntimeVersion()), SessionName: strings.TrimSpace(req.GetSessionName()),
		StartedAt: now,
	}
	if session.Interval == "" {
		session.Interval = "1m"
	}
	if req.GetStartTimeMs() != 0 {
		value := req.GetStartTimeMs()
		session.StartTimeMs = &value
	}
	if req.GetEndTimeMs() != 0 {
		value := req.GetEndTimeMs()
		session.EndTimeMs = &value
	}
	return session
}

func strategyTargetFact(sessionID string, target strategyLeverageTarget, previous, confirmed int32, now time.Time) domain.SessionTargetLeverageFact {
	return domain.SessionTargetLeverageFact{
		SessionID: sessionID, VenueID: target.meta.VenueID, Exchange: target.meta.Exchange,
		Environment: target.meta.Environment, Market: target.meta.Market, Symbol: target.symbol,
		EffectiveLeverage: target.target, LeverageSource: target.source,
		PreviousLeverage: optionalPositiveInt32(previous), ConfirmedLeverage: confirmed,
		ConfirmedAt: now, CreatedAt: now,
	}
}

func strategyStartSuccessResponse(
	facts []domain.SessionTargetLeverageFact,
	results []*portfoliov1.FuturesLeverageTargetResult,
	targets []strategyLeverageTarget,
	confirmedModes confirmedFuturesModes,
) *portfoliov1.CommitStrategySessionStartResponse {
	protoFacts := make([]*portfoliov1.SessionTargetFact, 0, len(facts))
	for index, fact := range facts {
		var target *strategyLeverageTarget
		if index < len(targets) {
			target = &targets[index]
		}
		protoFacts = append(protoFacts, toProtoSessionTargetLeverageFactWithModes(fact, target, confirmedModes))
	}
	return &portfoliov1.CommitStrategySessionStartResponse{
		Ok: true, ConfirmedTargetFacts: protoFacts, TargetResults: results,
	}
}

func strategyStartIssueResponse(issue *portfoliov1.PreflightIssue) *portfoliov1.CommitStrategySessionStartResponse {
	return &portfoliov1.CommitStrategySessionStartResponse{Ok: false, Issues: []*portfoliov1.PreflightIssue{issue}, Code: issue.GetCode()}
}

func strategyIssue(code, message string, environment domain.Environment, exchangeValue domain.Exchange, market domain.Market, symbol string, retryable bool) *portfoliov1.PreflightIssue {
	return &portfoliov1.PreflightIssue{
		Code: code, Message: message, Environment: int32(environment),
		Exchange: int32(exchangeValue), Market: int32(market), Symbol: symbol,
		Retryable: retryable, Source: "launch_coordinator",
	}
}

func leverageTargetIssue(code string, target *strategyLeverageTarget, err error, message string) *portfoliov1.PreflightIssue {
	return strategyIssue(code, message, target.meta.Environment, target.meta.Exchange, target.meta.Market, target.symbol, retryableAdapterError(err))
}

func retryableAdapterError(err error) bool {
	if err == nil {
		return false
	}
	var typed adapter.Error
	if errors.As(err, &typed) {
		return typed.Retryable
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return false
	}
}

func optionalPositiveInt32(value int32) *int32 {
	if value <= 0 {
		return nil
	}
	return &value
}

func strategyTargetResult(target strategyLeverageTarget, previous, current, confirmed *int32, changeRequired bool, resultStatus, code, message string, retryable bool) *portfoliov1.FuturesLeverageTargetResult {
	result := &portfoliov1.FuturesLeverageTargetResult{
		VenueId: target.meta.VenueID, Exchange: int32(target.meta.Exchange), Market: int32(target.meta.Market),
		Symbol: target.symbol, EffectiveLeverage: uint32(target.target), LeverageSource: target.source,
		ChangeRequired: changeRequired, Status: resultStatus,
		ErrorCode: code, ErrorMessage: message, Retryable: retryable,
	}
	if previous != nil && *previous > 0 {
		value := uint32(*previous)
		result.PreviousLeverage = &value
	}
	if current != nil && *current > 0 {
		value := uint32(*current)
		result.CurrentLeverage = &value
	}
	if confirmed != nil && *confirmed > 0 {
		value := uint32(*confirmed)
		result.ConfirmedLeverage = &value
	}
	return result
}

func toProtoSessionTargetLeverageFact(
	fact domain.SessionTargetLeverageFact,
) *portfoliov1.SessionTargetFact {
	return toProtoSessionTargetLeverageFactWithModes(fact, nil, confirmedFuturesModes{})
}

func toProtoSessionTargetLeverageFactWithModes(
	fact domain.SessionTargetLeverageFact,
	target *strategyLeverageTarget,
	confirmedModes confirmedFuturesModes,
) *portfoliov1.SessionTargetFact {
	result := &portfoliov1.SessionTargetFact{
		SessionId: fact.SessionID, VenueId: fact.VenueID, Exchange: int32(fact.Exchange),
		Environment: int32(fact.Environment), Market: int32(fact.Market), Symbol: fact.Symbol,
		EffectiveLeverage: uint32(fact.EffectiveLeverage), LeverageSource: fact.LeverageSource,
		ConfirmedLeverage: uint32(fact.ConfirmedLeverage),
	}
	if target != nil {
		result.RequiredMarginMode = target.requiredMarginMode
		result.RequiredPositionMode = target.requiredPositionMode
		result.ConfirmedPositionMode = confirmedModes.PositionModeByVenue[target.meta.VenueID]
		result.ConfirmedMarginMode = confirmedModes.MarginModeByTarget[futuresModeTargetKey{
			VenueID: target.meta.VenueID, Market: target.meta.Market, Symbol: target.symbol,
		}]
	}
	if fact.PreviousLeverage != nil && *fact.PreviousLeverage > 0 {
		value := uint32(*fact.PreviousLeverage)
		result.PreviousLeverage = &value
	}
	if !fact.ConfirmedAt.IsZero() {
		result.ConfirmedAt = timestamppb.New(fact.ConfirmedAt)
	}
	if !fact.CreatedAt.IsZero() {
		result.CreatedAt = timestamppb.New(fact.CreatedAt)
	}
	return result
}

func (s *PortfolioGRPCService) previewStrategyFuturesLeverage(
	ctx context.Context,
	portfolio domain.Portfolio,
	required *portfoliov1.RequiredSymbol,
) (*portfoliov1.FuturesLeveragePreview, *portfoliov1.PreflightIssue, error) {
	exchangeValue := domain.Exchange(required.GetExchange())
	market := domain.Market(required.GetMarket())
	symbol := strings.ToUpper(strings.TrimSpace(required.GetSymbol()))
	target := int32(required.GetEffectiveLeverage())
	preview := &portfoliov1.FuturesLeveragePreview{
		Exchange: int32(exchangeValue), Market: int32(market), Symbol: symbol,
		EffectiveLeverage: required.GetEffectiveLeverage(), LeverageSource: strings.TrimSpace(required.GetLeverageSource()),
	}
	if !required.GetOrderTarget() && required.GetEffectiveLeverage() != 0 {
		issue := strategyIssue("INVALID_LEVERAGE_TARGET", "non-order targets cannot carry leverage", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false)
		preview.Status, preview.ErrorCode, preview.ErrorMessage = adapter.FuturesLeverageStatusUnknown, issue.GetCode(), issue.GetMessage()
		return preview, issue, nil
	}
	if target <= 0 {
		issue := strategyIssue("INVALID_LEVERAGE", "Futures order target leverage must be a positive whole number", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false)
		preview.Status, preview.ErrorCode, preview.ErrorMessage = adapter.FuturesLeverageStatusUnknown, issue.GetCode(), issue.GetMessage()
		return preview, issue, nil
	}
	if exchangeValue != domain.ExchangeBinance || market != domain.MarketPerpetualFutures {
		issue := strategyIssue(leverageCodeUnsupported, "Futures execution route is unsupported", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false)
		preview.Status, preview.ErrorCode, preview.ErrorMessage = adapter.FuturesLeverageStatusUnsupported, issue.GetCode(), issue.GetMessage()
		return preview, issue, nil
	}
	if environmentFromPortfolio(portfolio) == domain.EnvironmentLive {
		issue := strategyIssue(leverageCodeLiveGuard, "live strategy execution remains rollout guarded", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false)
		preview.Status, preview.ErrorCode, preview.ErrorMessage = adapter.FuturesLeverageStatusUnsupported, issue.GetCode(), issue.GetMessage()
		return preview, issue, nil
	}
	meta, err := s.repo.ResolveVenueRouteMeta(ctx, portfolio.PortfolioID, exchangeValue, market)
	if err != nil {
		if !errors.Is(err, repository.ErrNotFound) {
			return nil, nil, err
		}
		issue := strategyIssue(leverageCodeQueryFailed, "failed to resolve Futures venue", environmentFromPortfolio(portfolio), exchangeValue, market, symbol, false)
		preview.Status, preview.ErrorCode, preview.ErrorMessage, preview.Retryable = adapter.FuturesLeverageStatusReadFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()
		return preview, issue, nil
	}
	preview.VenueId = meta.VenueID
	if environmentFromPortfolio(portfolio) == domain.EnvironmentBacktest {
		value := uint32(target)
		preview.CurrentLeverage = &value
		preview.Status = adapter.FuturesLeverageStatusUnchanged
		return preview, nil, nil
	}
	resolved := strategyLeverageTarget{meta: meta, symbol: symbol, target: target, source: required.GetLeverageSource()}
	if issue := s.prepareStrategyLeverageExchange(ctx, portfolio, &resolved); issue != nil {
		preview.Status, preview.ErrorCode, preview.ErrorMessage, preview.Retryable = adapter.FuturesLeverageStatusReadFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()
		return preview, issue, nil
	}
	current, err := resolved.manager.GetFuturesLeverage(ctx, resolved.exchangeReq)
	if err != nil || current.Leverage < 0 {
		issue := leverageTargetIssue(leverageCodeQueryFailed, &resolved, err, "failed to read Futures leverage for preview")
		preview.Status, preview.ErrorCode, preview.ErrorMessage, preview.Retryable = adapter.FuturesLeverageStatusReadFailed, issue.GetCode(), issue.GetMessage(), issue.GetRetryable()
		return preview, issue, nil
	}
	value := uint32(current.Leverage)
	preview.CurrentLeverage = &value
	preview.ChangeRequired = current.Leverage != target
	if preview.ChangeRequired {
		preview.Status = adapter.FuturesLeverageStatusChangeRequired
	} else {
		preview.Status = adapter.FuturesLeverageStatusUnchanged
	}
	return preview, nil, nil
}
