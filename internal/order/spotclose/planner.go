package spotclose

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Planner struct {
	deps Dependencies
}

func NewPlanner(deps Dependencies) *Planner {
	if deps.Now == nil {
		deps.Now = time.Now
	}
	if deps.LeaseTTL <= 0 {
		deps.LeaseTTL = 5 * time.Minute
	}
	return &Planner{deps: deps}
}

type routeKey struct {
	VenueID     int64
	Exchange    domain.Exchange
	Environment domain.Environment
	Market      domain.Market
}

type closeCandidate struct {
	resolved ResolvedTarget
	rule     adapter.SpotSymbolRule
	key      LeaseKey
}

type planningState struct {
	candidates []closeCandidate
	accounts   map[routeKey]adapter.PortfolioSnapshot
	facts      map[LeaseKey]orderrisk.SpotRiskFacts
	plans      []TargetPlan
}

func (p *Planner) Close(ctx context.Context, req Request) (Result, error) {
	if err := p.validateDependencies(); err != nil {
		return failedResult(req, CodeFactsUnavailable), err
	}
	if err := validateRequest(req); err != nil {
		return failedResult(req, CodeRouteMismatch), err
	}

	candidates, canonicalTargets, err := p.discover(ctx, req)
	if err != nil {
		code := closeErrorCode(err, CodeRouteMismatch)
		return failedResult(req, code), &CloseError{Code: code, Message: err.Error()}
	}
	requestHash, err := hashRequest(req, canonicalTargets)
	if err != nil {
		return failedResult(req, CodeFactsUnavailable), &CloseError{Code: CodeFactsUnavailable, Message: err.Error()}
	}
	owner := Owner{SessionID: strings.TrimSpace(req.SessionID), OperationID: strings.TrimSpace(req.OperationID)}
	shell := Operation{
		Owner: owner, UserID: req.UserID, PortfolioID: req.PortfolioID, StrategyID: req.StrategyID,
		RequestHash: requestHash, Phase: StatusPlanning, Status: StatusPlanning,
		Targets: candidateShells(candidates),
	}
	existing, created, err := p.deps.Store.CreateOrLoadOperation(ctx, shell)
	if err != nil {
		code := closeErrorCode(err, CodeFactsUnavailable)
		return failedResult(req, code), &CloseError{Code: code, Message: err.Error()}
	}
	if !created && existing.FinalResult != nil {
		return cloneResult(*existing.FinalResult), nil
	}

	leaseKeys := candidateLeaseKeys(candidates)
	leases, err := p.deps.Store.AcquireLeases(ctx, owner, leaseKeys, p.deps.Now().UTC().Add(p.deps.LeaseTTL))
	if err != nil {
		code := closeErrorCode(err, CodeFactsUnavailable)
		if errors.Is(err, ErrLeaseConflict) {
			code = CodeLeaseConflict
		}
		result := failedResult(req, code)
		return result, &CloseError{Code: code, Message: err.Error()}
	}
	if p.deps.AfterLeaseAcquire != nil {
		p.deps.AfterLeaseAcquire()
	}

	existingPlans := make(map[LeaseKey]TargetPlan)
	hadAcceptedOrder := false
	if !created {
		var recoveryErr error
		existingPlans, hadAcceptedOrder, recoveryErr = p.recoverExistingTargets(ctx, req, owner, candidates, leases, existing)
		if recoveryErr != nil {
			if errors.Is(recoveryErr, ErrLeaseConflict) || errors.Is(recoveryErr, ErrTargetNotClaimable) {
				result := Result{
					Status: ResultStopFailed, Code: CodeLeaseConflict,
					Results: targetResultsFromPlans(existing.Targets), OperationID: owner.OperationID,
				}
				return result, &CloseError{Code: CodeLeaseConflict, Message: recoveryErr.Error()}
			}
			return p.failAfterSend(
				ctx, req, owner, leases, targetResultsFromPlans(existing.Targets),
				firstCandidate(candidates), closeErrorCode(recoveryErr, CodeExecutionFailed), recoveryErr,
			)
		}
	}

	state, err := p.planWhileFenced(ctx, req, candidates, leases)
	if err != nil {
		code := closeErrorCode(err, CodeFactsUnavailable)
		if hadAcceptedOrder {
			return p.failAfterSend(ctx, req, owner, leases, targetResultsFromPlanMap(existingPlans, candidates), firstCandidate(candidates), code, err)
		}
		return p.failBeforeSend(ctx, req, owner, leases, state.plans, code, err)
	}
	if !created {
		if err := mergeExistingPlans(&state, existingPlans, leases); err != nil {
			code := closeErrorCode(err, CodeFactsUnavailable)
			if hadAcceptedOrder {
				return p.failAfterSend(ctx, req, owner, leases, targetResultsFromPlanMap(existingPlans, candidates), firstCandidate(candidates), code, err)
			}
			return p.failBeforeSend(ctx, req, owner, leases, state.plans, code, err)
		}
	}
	if err := p.deps.Store.PersistPlan(ctx, owner, persistablePlans(state.plans)); err != nil {
		if hadAcceptedOrder {
			return p.failAfterSend(ctx, req, owner, leases, targetResultsFromPlanMap(existingPlans, candidates), firstCandidate(candidates), CodeFactsUnavailable, err)
		}
		return p.failBeforeSend(ctx, req, owner, leases, state.plans, CodeFactsUnavailable, err)
	}

	results, failedCandidate, execErr := p.executePlan(ctx, req, owner, leases, state)
	if execErr != nil {
		if errors.Is(execErr, ErrTargetNotClaimable) || errors.Is(execErr, ErrLeaseConflict) {
			return Result{
				Status: ResultStopFailed, Code: CodeLeaseConflict, Results: results,
				OperationID: owner.OperationID,
			}, &CloseError{Code: CodeLeaseConflict, Message: execErr.Error()}
		}
		code := closeErrorCode(execErr, CodeExecutionFailed)
		return p.failAfterSend(ctx, req, owner, leases, results, failedCandidate, code, execErr)
	}

	finalSnapshots, err := p.readFinalSnapshots(ctx, req, state)
	if err != nil {
		return p.failAfterSend(ctx, req, owner, leases, results, firstCandidate(state.candidates), CodeResidualBalance, err)
	}
	result := Result{
		Status: ResultStopped, Results: results, FinalSnapshots: finalSnapshots,
		OperationID: owner.OperationID,
	}
	if err := p.deps.Store.CompleteOperation(ctx, owner, result); err != nil {
		return p.failAfterSend(ctx, req, owner, leases, results, firstCandidate(state.candidates), CodeFactsUnavailable, err)
	}
	if err := p.releaseSafely(ctx, owner, leases); err != nil {
		result.Status = ResultStopFailed
		result.Code = CodeLeaseReleaseFailed
		_ = p.deps.Store.CompleteOperation(ctx, owner, result)
		return result, &CloseError{Code: CodeLeaseReleaseFailed, Message: err.Error()}
	}
	return result, nil
}

func (p *Planner) recoverExistingTargets(
	ctx context.Context,
	req Request,
	owner Owner,
	candidates []closeCandidate,
	leases []Lease,
	existing Operation,
) (map[LeaseKey]TargetPlan, bool, error) {
	byKey := make(map[LeaseKey]TargetPlan, len(existing.Targets))
	candidateByKey := make(map[LeaseKey]closeCandidate, len(candidates))
	leaseByKey := make(map[LeaseKey]Lease, len(leases))
	for _, candidate := range candidates {
		candidateByKey[candidate.key] = candidate
	}
	for _, lease := range leases {
		leaseByKey[lease.Key] = lease
	}
	hadAccepted := false
	for _, plan := range existing.Targets {
		key := LeaseKey{
			VenueID: plan.Target.VenueID, Exchange: plan.Target.Exchange,
			Market: plan.Target.Market, BaseAsset: normalizeAsset(plan.BaseAsset),
		}
		candidate, ok := candidateByKey[key]
		if !ok || normalizeTarget(plan.Target) != candidate.resolved.Target {
			return byKey, hadAccepted, &CloseError{Code: CodeOperationConflict, Message: "durable Spot close target does not match the canonical request"}
		}
		plan.Target = normalizeTarget(plan.Target)
		plan.BaseAsset = key.BaseAsset
		switch plan.Status {
		case StatusPlanning, StatusPlanned, StatusAlreadyClosed:
			byKey[key] = plan
			continue
		case StatusTerminal:
			hadAccepted = true
			byKey[key] = plan
			continue
		case StatusSending, StatusSubmitted, StatusRecovering, StatusFailed:
		default:
			return byKey, hadAccepted, &CloseError{Code: CodeExecutionFailed, Message: "durable Spot close target has an unrecoverable state: " + plan.Status}
		}

		response, err := p.deps.AttemptResolver.ResolveOrderAttempt(ctx, &orderv1.ResolveOrderAttemptRequest{
			PortfolioId: req.PortfolioID, IntentId: plan.IntentID,
			AttemptId: plan.AttemptID, ClientOrderId: plan.ClientOrderID,
		})
		if err != nil {
			return byKey, true, &CloseError{Code: CodeExecutionFailed, Message: "resolve durable Spot close attempt: " + err.Error()}
		}
		if response != nil && response.GetOrder() != nil {
			hadAccepted = true
			order := response.GetOrder()
			exchangeOrderID := nonEmpty(order.GetExchangeOrderId(), plan.ExchangeOrderID)
			if exchangeOrderID == "" {
				return byKey, true, &CloseError{Code: CodeExecutionFailed, Message: "resolved Spot close attempt has no exchange order identity"}
			}
			if err := p.deps.Store.RecordSubmission(ctx, owner, key, Submission{
				AttemptID: nonEmpty(response.GetAttemptId(), plan.AttemptID),
				OrderID:   nonEmpty(order.GetOrderId(), plan.OrderID), ExchangeOrderID: exchangeOrderID,
				Status: order.GetStatus(),
			}); err != nil {
				return byKey, true, err
			}
			terminal := protoOrderState(order)
			if !isTerminalOrderStatus(terminal.Status) {
				terminal, err = p.deps.Waiter.WaitTerminal(ctx, adapter.Route{
					VenueID: candidate.resolved.Target.VenueID, Exchange: candidate.resolved.Target.Exchange,
					Environment: candidate.resolved.Environment, Market: candidate.resolved.Target.Market,
				}, candidate.resolved.Target.Symbol, exchangeOrderID)
				if err != nil {
					return byKey, true, &CloseError{Code: CodeExecutionFailed, Message: "wait for recovered Spot close order: " + err.Error()}
				}
			}
			if err := validateTerminalFill(terminal, plan.PlannedQtyDecimal); err != nil {
				return byKey, true, &CloseError{Code: CodeTerminalMismatch, Message: err.Error()}
			}
			plan.Status = StatusTerminal
			plan.AttemptID = nonEmpty(response.GetAttemptId(), plan.AttemptID)
			plan.OrderID = nonEmpty(order.GetOrderId(), plan.OrderID)
			plan.ExchangeOrderID = exchangeOrderID
			result := targetResult(plan, "FILLED", "", "")
			if err := p.deps.Store.RecordTargetResult(ctx, owner, result); err != nil {
				return byKey, true, err
			}
			byKey[key] = plan
			continue
		}

		if !authoritativeAttemptAbsence(response) {
			return byKey, true, &CloseError{Code: CodeExecutionFailed, Message: "Spot close attempt acceptance remains unresolved"}
		}
		lease, ok := leaseByKey[key]
		if !ok || lease.Generation <= plan.LeaseGeneration {
			return byKey, false, ErrLeaseConflict
		}
		if err := p.deps.Store.ResetTargetForRetry(ctx, owner, lease); err != nil {
			return byKey, false, err
		}
		plan.Status = StatusPlanned
		plan.AttemptID, plan.OrderID, plan.ExchangeOrderID = "", "", ""
		plan.LeaseGeneration = lease.Generation
		byKey[key] = plan
	}
	if len(byKey) != len(candidates) {
		return byKey, hadAccepted, &CloseError{Code: CodeOperationConflict, Message: "durable Spot close target set is incomplete"}
	}
	return byKey, hadAccepted, nil
}

func authoritativeAttemptAbsence(response *orderv1.ResolveOrderAttemptResponse) bool {
	return response != nil && response.GetOrder() == nil &&
		strings.EqualFold(strings.TrimSpace(response.GetAttemptStatus()), "FAILED") &&
		strings.Contains(strings.ToLower(response.GetErrorMessage()), "no local execution record")
}

func mergeExistingPlans(state *planningState, existing map[LeaseKey]TargetPlan, leases []Lease) error {
	leaseByKey := make(map[LeaseKey]Lease, len(leases))
	for _, lease := range leases {
		leaseByKey[lease.Key] = lease
	}
	for index, candidate := range state.candidates {
		old, ok := existing[candidate.key]
		if !ok {
			return &CloseError{Code: CodeOperationConflict, Message: "durable Spot close target is missing"}
		}
		fresh := state.plans[index]
		switch old.Status {
		case StatusTerminal:
			state.plans[index] = old
		case StatusAlreadyClosed:
			if fresh.Status != StatusAlreadyClosed {
				return &CloseError{Code: CodeResidualBalance, Message: "an already-closed Spot target acquired a new balance during restart"}
			}
			old.LeaseGeneration = leaseByKey[candidate.key].Generation
			state.plans[index] = old
		case StatusPlanning:
			// The process stopped before a durable quantity existed. The fresh,
			// fully fenced plan is authoritative.
		case StatusPlanned:
			if strings.TrimSpace(old.PlannedQtyDecimal) != "" && !decimalsEqual(old.PlannedQtyDecimal, fresh.PlannedQtyDecimal) {
				return &CloseError{Code: CodeResidualBalance, Message: "durable Spot close quantity changed during restart"}
			}
			fresh.IntentID = nonEmpty(old.IntentID, fresh.IntentID)
			fresh.ClientOrderID = nonEmpty(old.ClientOrderID, fresh.ClientOrderID)
			fresh.LeaseGeneration = leaseByKey[candidate.key].Generation
			state.plans[index] = fresh
		default:
			return &CloseError{Code: CodeExecutionFailed, Message: "Spot close target recovery did not reach a resumable state"}
		}
	}
	return nil
}

func persistablePlans(plans []TargetPlan) []TargetPlan {
	out := make([]TargetPlan, 0, len(plans))
	for _, plan := range plans {
		if plan.Status == StatusTerminal {
			continue
		}
		out = append(out, plan)
	}
	return out
}

func targetResultsFromPlans(plans []TargetPlan) []TargetResult {
	out := make([]TargetResult, 0, len(plans))
	for _, plan := range plans {
		status := plan.Status
		if status == StatusTerminal {
			status = "FILLED"
		}
		out = append(out, targetResult(plan, status, plan.Code, plan.Message))
	}
	return out
}

func targetResultsFromPlanMap(plans map[LeaseKey]TargetPlan, candidates []closeCandidate) []TargetResult {
	ordered := make([]TargetPlan, 0, len(candidates))
	for _, candidate := range candidates {
		if plan, ok := plans[candidate.key]; ok {
			ordered = append(ordered, plan)
		}
	}
	return targetResultsFromPlans(ordered)
}

func (p *Planner) validateDependencies() error {
	if p == nil {
		return errors.New("Spot close planner is unavailable")
	}
	missing := make([]string, 0)
	if p.deps.Resolver == nil {
		missing = append(missing, "resolver")
	}
	if p.deps.Metadata == nil {
		missing = append(missing, "metadata reader")
	}
	if p.deps.Account == nil {
		missing = append(missing, "account reader")
	}
	if p.deps.Facts == nil {
		missing = append(missing, "risk facts reader")
	}
	if p.deps.Store == nil {
		missing = append(missing, "operation store")
	}
	if p.deps.Placer == nil {
		missing = append(missing, "audited order placer")
	}
	if p.deps.Waiter == nil {
		missing = append(missing, "terminal order waiter")
	}
	if p.deps.AttemptResolver == nil {
		missing = append(missing, "attempt resolver")
	}
	if p.deps.Reconciler == nil {
		missing = append(missing, "synchronous reconciler")
	}
	if len(missing) > 0 {
		return fmt.Errorf("Spot close dependencies unavailable: %s", strings.Join(missing, ", "))
	}
	return nil
}

func validateRequest(req Request) error {
	if req.UserID <= 0 || req.PortfolioID <= 0 || req.StrategyID <= 0 {
		return errors.New("user_id, portfolio_id, and strategy_id are required")
	}
	if strings.TrimSpace(req.SessionID) == "" || strings.TrimSpace(req.OperationID) == "" {
		return errors.New("session_id and operation_id are required")
	}
	if len(req.Targets) == 0 {
		return errors.New("at least one Spot close target is required")
	}
	return nil
}

func (p *Planner) discover(ctx context.Context, req Request) ([]closeCandidate, []Target, error) {
	resolved := make([]ResolvedTarget, 0, len(req.Targets))
	canonicalTargets := make([]Target, 0, len(req.Targets))
	seenTargets := make(map[Target]struct{}, len(req.Targets))
	for _, raw := range req.Targets {
		target := normalizeTarget(raw)
		if target.VenueID <= 0 || target.Exchange != domain.ExchangeBinance || target.Market != domain.MarketSpot || target.Symbol == "" {
			return nil, nil, &CloseError{Code: CodeRouteMismatch, Message: "target must be an owned Binance Spot route"}
		}
		item, err := p.deps.Resolver.ResolveSpotCloseTarget(ctx, req, target)
		if err != nil {
			return nil, nil, err
		}
		item.Target = normalizeTarget(item.Target)
		if item.Target != target || item.Environment == domain.EnvironmentLive {
			return nil, nil, &CloseError{Code: CodeRouteMismatch, Message: "resolved Spot target route does not match request or is rollout-guarded Live"}
		}
		resolved = append(resolved, item)
		if _, duplicate := seenTargets[target]; !duplicate {
			seenTargets[target] = struct{}{}
			canonicalTargets = append(canonicalTargets, target)
		}
	}
	sortTargets(canonicalTargets)

	byRoute := groupResolvedTargets(resolved)
	merged := make(map[LeaseKey]closeCandidate)
	for key, items := range byRoute {
		symbols := resolvedSymbols(items)
		snapshot, err := p.deps.Metadata.ReadSpotSymbolRulesSnapshot(ctx, metadataRequest(key, items[0], symbols))
		if err != nil {
			return nil, nil, err
		}
		for _, item := range items {
			rule, err := strictRule(snapshot, item.Target.Symbol)
			if err != nil {
				return nil, nil, err
			}
			leaseKey := LeaseKey{VenueID: item.Target.VenueID, Exchange: item.Target.Exchange, Market: item.Target.Market, BaseAsset: normalizeAsset(rule.BaseAsset)}
			candidate := closeCandidate{resolved: item, rule: rule, key: leaseKey}
			if current, ok := merged[leaseKey]; !ok || candidate.resolved.Target.Symbol < current.resolved.Target.Symbol {
				merged[leaseKey] = candidate
			}
		}
	}
	candidates := make([]closeCandidate, 0, len(merged))
	for _, item := range merged {
		candidates = append(candidates, item)
	}
	sort.Slice(candidates, func(i, j int) bool { return lessLeaseKey(candidates[i].key, candidates[j].key) })
	return candidates, canonicalTargets, nil
}

func (p *Planner) planWhileFenced(ctx context.Context, req Request, candidates []closeCandidate, leases []Lease) (planningState, error) {
	state := planningState{
		candidates: append([]closeCandidate(nil), candidates...),
		accounts:   make(map[routeKey]adapter.PortfolioSnapshot),
		facts:      make(map[LeaseKey]orderrisk.SpotRiskFacts),
		plans:      candidateShells(candidates),
	}
	leaseByKey := make(map[LeaseKey]Lease, len(leases))
	for _, lease := range leases {
		leaseByKey[lease.Key] = lease
	}

	byRoute := groupCandidates(candidates)
	for key, items := range byRoute {
		symbols := candidateSymbols(items)
		fresh, err := p.deps.Metadata.ReadSpotSymbolRulesSnapshot(ctx, metadataRequest(key, items[0].resolved, symbols))
		if err != nil {
			return state, &CloseError{Code: CodeFactsUnavailable, Message: err.Error()}
		}
		for index := range items {
			rule, err := strictRule(fresh, items[index].resolved.Target.Symbol)
			if err != nil {
				return state, err
			}
			if normalizeAsset(rule.BaseAsset) != items[index].key.BaseAsset {
				return state, &CloseError{Code: CodeFactsUnavailable, Message: "fresh Spot symbol-to-asset mapping changed after fencing"}
			}
			items[index].rule = rule
			replaceCandidate(state.candidates, items[index])
		}
		account, err := p.deps.Account.ReadPortfolioSnapshot(ctx, accountRequest(key, items[0].resolved, symbols, req))
		if err != nil {
			return state, &CloseError{Code: CodeFactsUnavailable, Message: err.Error()}
		}
		if err := validateAccountRoute(key, req, account); err != nil {
			return state, err
		}
		state.accounts[key] = account
	}

	for index, candidate := range state.candidates {
		key := routeKeyFor(candidate.resolved)
		account := state.accounts[key]
		facts, err := p.deps.Facts.ReadSpotRiskFacts(ctx, riskRequest(req, candidate, "", account))
		if err != nil {
			return state, &CloseError{Code: CodeFactsUnavailable, Message: err.Error()}
		}
		if err := validateFreshFacts(candidate, facts); err != nil {
			return state, err
		}
		if len(facts.OpenOrders) > 0 {
			return state, &CloseError{Code: CodeOpenOrder, Message: "Spot route has an open order"}
		}
		free, locked, err := exactAssetBalance(account, candidate.key.BaseAsset)
		if err != nil {
			return state, &CloseError{Code: CodeFactsUnavailable, Message: err.Error()}
		}
		state.plans[index].LeaseGeneration = leaseByKey[candidate.key].Generation
		state.plans[index].PlannedQtyDecimal = free
		state.plans[index].IntentID, state.plans[index].ClientOrderID = deterministicOrderIdentities(Owner{SessionID: req.SessionID, OperationID: req.OperationID}, candidate.key)
		if !decimalIsZero(locked) {
			state.plans[index].Status = StatusFailed
			state.plans[index].Code = CodeLockedBalance
			return state, &CloseError{Code: CodeLockedBalance, Message: "target asset has a non-zero locked balance"}
		}
		if decimalIsZero(free) {
			state.plans[index].Status = StatusAlreadyClosed
			state.facts[candidate.key] = facts
			continue
		}
		reviewReq := riskRequest(req, candidate, free, account)
		violation := orderrisk.ReviewSpotFacts(reviewReq, riskSnapshot(account), facts)
		if violation.Code != "" {
			code := classifyPlanningViolation(violation.Code)
			state.plans[index].Status = StatusFailed
			state.plans[index].Code = code
			state.plans[index].Message = violation.Code
			return state, &CloseError{Code: code, Message: violation.Code}
		}
		state.plans[index].Status = StatusPlanned
		state.facts[candidate.key] = facts
	}
	return state, nil
}

func (p *Planner) executePlan(ctx context.Context, req Request, owner Owner, leases []Lease, state planningState) ([]TargetResult, closeCandidate, error) {
	leaseByKey := make(map[LeaseKey]Lease, len(leases))
	for _, lease := range leases {
		leaseByKey[lease.Key] = lease
	}
	results := make([]TargetResult, 0, len(state.plans))
	for index, plan := range state.plans {
		candidate := state.candidates[index]
		if plan.Status == StatusTerminal {
			results = append(results, targetResult(plan, "FILLED", "", ""))
			continue
		}
		if plan.Status == StatusAlreadyClosed {
			result := targetResult(plan, StatusAlreadyClosed, "", "")
			results = append(results, result)
			_ = p.deps.Store.RecordTargetResult(ctx, owner, result)
			continue
		}
		claimed, err := p.deps.Store.ClaimTarget(ctx, owner, candidate.key)
		if err != nil {
			return appendFailureResults(results, state.plans[index:], CodeExecutionFailed, err.Error()), candidate, err
		}
		lease := leaseByKey[candidate.key]
		admission := AdmissionOwner{
			Owner: owner, BaseAsset: candidate.key.BaseAsset, Generation: lease.Generation,
			IntentID: claimed.IntentID, ClientOrderID: claimed.ClientOrderID,
		}
		facts := state.facts[candidate.key]
		markPrice := decimalFloat(facts.ReferencePriceDecimal)
		placeReq := &orderv1.PlaceOrderRequest{
			PortfolioId: req.PortfolioID, StrategyId: req.StrategyID, SessionId: owner.SessionID,
			IntentId: claimed.IntentID, Exchange: int32(candidate.resolved.Target.Exchange),
			Market: int32(candidate.resolved.Target.Market), Symbol: candidate.resolved.Target.Symbol,
			Side: "SELL", Qty: decimalFloat(claimed.PlannedQtyDecimal), QtyDecimal: claimed.PlannedQtyDecimal,
			MarkPrice: markPrice, MarkPriceDecimal: facts.ReferencePriceDecimal,
			OrderType: "MARKET", ReduceOnly: true,
		}
		response, err := p.deps.Placer.PlaceOrder(WithAdmissionOwner(ctx, admission), placeReq)
		if err != nil {
			failed := targetResult(claimed, StatusFailed, CodeExecutionFailed, "audited order placement failed")
			_ = p.deps.Store.RecordTargetResult(ctx, owner, failed)
			return append(results, appendFailureResults([]TargetResult{failed}, state.plans[index+1:], CodeExecutionFailed, "not attempted")...), candidate, err
		}
		if response == nil || response.GetOrder() == nil {
			err := errors.New("audited PlaceOrder returned no exchange order")
			failed := targetResult(claimed, StatusFailed, CodeExecutionFailed, err.Error())
			_ = p.deps.Store.RecordTargetResult(ctx, owner, failed)
			return append(results, appendFailureResults([]TargetResult{failed}, state.plans[index+1:], CodeExecutionFailed, "not attempted")...), candidate, err
		}
		order := response.GetOrder()
		if err := p.deps.Store.RecordSubmission(ctx, owner, candidate.key, Submission{
			AttemptID: response.GetAttemptId(), OrderID: order.GetOrderId(), ExchangeOrderID: order.GetExchangeOrderId(), Status: order.GetStatus(),
		}); err != nil {
			return results, candidate, err
		}
		terminal := protoOrderState(order)
		if !isTerminalOrderStatus(terminal.Status) {
			terminal, err = p.deps.Waiter.WaitTerminal(ctx, adapter.Route{
				VenueID: candidate.resolved.Target.VenueID, Exchange: candidate.resolved.Target.Exchange,
				Environment: candidate.resolved.Environment, Market: candidate.resolved.Target.Market,
			}, candidate.resolved.Target.Symbol, order.GetExchangeOrderId())
			if err != nil {
				failed := targetResult(claimed, StatusFailed, CodeExecutionFailed, "terminal order wait failed")
				failed.OrderID = order.GetOrderId()
				_ = p.deps.Store.RecordTargetResult(ctx, owner, failed)
				return append(results, appendFailureResults([]TargetResult{failed}, state.plans[index+1:], CodeExecutionFailed, "not attempted")...), candidate, err
			}
		}
		if err := validateTerminalFill(terminal, claimed.PlannedQtyDecimal); err != nil {
			failed := targetResult(claimed, StatusFailed, CodeTerminalMismatch, err.Error())
			failed.OrderID = order.GetOrderId()
			_ = p.deps.Store.RecordTargetResult(ctx, owner, failed)
			return append(results, appendFailureResults([]TargetResult{failed}, state.plans[index+1:], CodeTerminalMismatch, "not attempted")...), candidate, err
		}
		filled := targetResult(claimed, "FILLED", "", "")
		filled.OrderID = order.GetOrderId()
		if err := p.deps.Store.RecordTargetResult(ctx, owner, filled); err != nil {
			return results, candidate, err
		}
		results = append(results, filled)
	}
	return results, closeCandidate{}, nil
}

func (p *Planner) readFinalSnapshots(ctx context.Context, req Request, state planningState) ([]*portfoliov1.VenueSnapshot, error) {
	byRoute := groupCandidates(state.candidates)
	plans := make(map[LeaseKey]TargetPlan, len(state.plans))
	for _, plan := range state.plans {
		plans[leaseKeyForTargetPlan(plan)] = plan
	}
	keys := make([]routeKey, 0, len(byRoute))
	for key := range byRoute {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return lessRouteKey(keys[i], keys[j]) })
	final := make([]*portfoliov1.VenueSnapshot, 0, len(keys))
	for _, key := range keys {
		items := byRoute[key]
		snapshot, err := p.deps.Account.ReadPortfolioSnapshot(ctx, accountRequest(key, items[0].resolved, candidateSymbols(items), req))
		if err != nil {
			return nil, fmt.Errorf("final authoritative Spot account reread: %w", err)
		}
		if err := validateAccountRoute(key, req, snapshot); err != nil {
			return nil, err
		}
		if key.Environment == domain.EnvironmentBacktest {
			snapshot, err = p.replayBacktestCloseLedger(ctx, req, snapshot, items, plans)
			if err != nil {
				return nil, fmt.Errorf("rebuild final Backtest Spot account from durable fills: %w", err)
			}
		}
		for _, candidate := range items {
			free, locked, err := exactAssetBalance(snapshot, candidate.key.BaseAsset)
			if err != nil {
				return nil, err
			}
			if !decimalIsZero(free) || !decimalIsZero(locked) {
				return nil, fmt.Errorf("%s has residual free=%s locked=%s", candidate.key.BaseAsset, free, locked)
			}
		}
		final = append(final, venueSnapshotFromAdapter(snapshot))
	}
	return final, nil
}

func (p *Planner) replayBacktestCloseLedger(
	ctx context.Context,
	req Request,
	snapshot adapter.PortfolioSnapshot,
	candidates []closeCandidate,
	plans map[LeaseKey]TargetPlan,
) (adapter.PortfolioSnapshot, error) {
	snapshot.Balances = append([]adapter.BalanceEntry(nil), snapshot.Balances...)
	for _, candidate := range candidates {
		plan, ok := plans[candidate.key]
		if !ok {
			return snapshot, fmt.Errorf("missing durable plan for %s", candidate.resolved.Target.Symbol)
		}
		if decimalIsZero(plan.PlannedQtyDecimal) {
			continue
		}
		resolved, err := p.deps.AttemptResolver.ResolveOrderAttempt(ctx, &orderv1.ResolveOrderAttemptRequest{
			PortfolioId:   req.PortfolioID,
			IntentId:      plan.IntentID,
			AttemptId:     plan.AttemptID,
			ClientOrderId: plan.ClientOrderID,
		})
		if err != nil {
			return snapshot, fmt.Errorf("resolve %s close attempt: %w", candidate.resolved.Target.Symbol, err)
		}
		if resolved == nil || resolved.GetOrder() == nil {
			return snapshot, fmt.Errorf("%s close attempt has no durable order", candidate.resolved.Target.Symbol)
		}
		order := resolved.GetOrder()
		if err := validateBacktestCloseOrder(req, candidate, plan, order); err != nil {
			return snapshot, err
		}
		if err := validateTerminalFill(protoOrderState(order), plan.PlannedQtyDecimal); err != nil {
			return snapshot, err
		}
		if len(resolved.GetFillDeltas()) == 0 {
			return snapshot, fmt.Errorf("%s close order has no durable fill deltas", candidate.resolved.Target.Symbol)
		}
		filledQty := new(big.Rat)
		filledQuote := new(big.Rat)
		tradeIDs := make(map[string]struct{}, len(resolved.GetFillDeltas()))
		for _, fill := range resolved.GetFillDeltas() {
			qty, quote, fee, feeAsset, tradeID, fillErr := exactBacktestCloseFill(req, candidate, order, fill)
			if fillErr != nil {
				return snapshot, fillErr
			}
			if _, duplicate := tradeIDs[tradeID]; duplicate {
				return snapshot, fmt.Errorf("%s close order repeats trade identity %s", candidate.resolved.Target.Symbol, tradeID)
			}
			tradeIDs[tradeID] = struct{}{}
			filledQty.Add(filledQty, qty)
			filledQuote.Add(filledQuote, quote)
			if err := adjustSnapshotAvailable(&snapshot, candidate.key.BaseAsset, new(big.Rat).Neg(qty)); err != nil {
				return snapshot, err
			}
			if err := adjustSnapshotAvailable(&snapshot, candidate.rule.QuoteAsset, quote); err != nil {
				return snapshot, err
			}
			if fee.Sign() > 0 {
				if err := adjustSnapshotAvailable(&snapshot, feeAsset, new(big.Rat).Neg(fee)); err != nil {
					return snapshot, err
				}
			}
		}
		planned, _ := parseUnsignedDecimal(plan.PlannedQtyDecimal)
		if filledQty.Cmp(planned) != 0 {
			return snapshot, fmt.Errorf("%s durable fill quantity does not equal planned close quantity", candidate.resolved.Target.Symbol)
		}
		if cumulative := strings.TrimSpace(order.GetCumulativeQuoteQtyDecimal()); cumulative != "" {
			expected, parseErr := parseUnsignedDecimal(cumulative)
			if parseErr != nil || filledQuote.Cmp(expected) != 0 {
				return snapshot, fmt.Errorf("%s durable fill quote total does not equal order cumulative quote", candidate.resolved.Target.Symbol)
			}
		}
	}
	snapshot.UpdatedAt = p.deps.Now().UTC()
	return snapshot, nil
}

func (p *Planner) failBeforeSend(ctx context.Context, req Request, owner Owner, leases []Lease, plans []TargetPlan, code string, cause error) (Result, error) {
	results := make([]TargetResult, 0, len(plans))
	failedAssigned := false
	for _, plan := range plans {
		status := StatusUnattempted
		planCode := ""
		message := "not attempted because planning failed"
		if plan.Status == StatusFailed && !failedAssigned {
			status, planCode, message, failedAssigned = StatusFailed, nonEmpty(plan.Code, code), nonEmpty(plan.Message, cause.Error()), true
		}
		if plan.Status == StatusAlreadyClosed {
			status, message = StatusAlreadyClosed, ""
		}
		results = append(results, targetResult(plan, status, planCode, message))
	}
	if !failedAssigned && len(results) > 0 {
		results[0].Status, results[0].Code, results[0].Message = StatusFailed, code, cause.Error()
	}
	_ = p.deps.Store.PersistPlan(ctx, owner, plans)
	result := Result{Status: ResultStopFailed, Code: code, Results: results, OperationID: owner.OperationID}
	_ = p.deps.Store.CompleteOperation(ctx, owner, result)
	if err := p.releaseSafely(ctx, owner, leases); err != nil {
		result.Code = CodeLeaseReleaseFailed
		_ = p.deps.Store.CompleteOperation(ctx, owner, result)
		return result, &CloseError{Code: CodeLeaseReleaseFailed, Message: err.Error()}
	}
	return result, &CloseError{Code: code, Message: cause.Error()}
}

func (p *Planner) failAfterSend(ctx context.Context, req Request, owner Owner, leases []Lease, results []TargetResult, candidate closeCandidate, code string, cause error) (Result, error) {
	result := Result{
		Status: ResultStopFailed, Code: code, Results: results,
		ReconciliationRequired: true, OperationID: owner.OperationID,
	}
	reconcileReq := SpotCloseReconciliationRequest{
		Owner: owner, Request: req, Route: candidate.resolved,
		FailureCode: code, TriggeredAt: p.deps.Now().UTC(),
	}
	runID, beginErr := p.deps.Reconciler.BeginSpotCloseRun(ctx, reconcileReq)
	if beginErr != nil || strings.TrimSpace(runID) == "" {
		_ = p.deps.Store.BlockLeases(ctx, owner, leases, CodeReconciliationPersist)
		result.Code = CodeReconciliationPersist
		_ = p.deps.Store.CompleteOperation(ctx, owner, result)
		message := "synchronous reconciliation row was not persisted"
		if beginErr != nil {
			message = beginErr.Error()
		}
		return result, &CloseError{Code: CodeReconciliationPersist, Message: message}
	}
	result.ReconciliationRunID = runID
	if blockErr := p.deps.Store.BlockLeases(ctx, owner, leases, code); blockErr != nil {
		result.Code = CodeLeaseReleaseFailed
		_ = p.deps.Store.CompleteOperation(ctx, owner, result)
		return result, &CloseError{Code: CodeLeaseReleaseFailed, Message: blockErr.Error()}
	}
	completeErr := p.deps.Reconciler.CompleteSpotCloseRun(ctx, runID, SpotCloseReconciliationResult{Status: ResultStopFailed, FailureCode: code})
	if completeErr != nil {
		result.Code = CodeReconciliationPersist
		_ = p.deps.Store.CompleteOperation(ctx, owner, result)
		return result, &CloseError{Code: CodeReconciliationPersist, Message: completeErr.Error()}
	}
	_ = p.deps.Store.CompleteOperation(ctx, owner, result)
	return result, &CloseError{Code: code, Message: cause.Error()}
}

func (p *Planner) releaseSafely(ctx context.Context, owner Owner, leases []Lease) error {
	if err := p.deps.Store.ReleaseLeases(ctx, owner, leases); err != nil {
		_ = p.deps.Store.BlockLeases(ctx, owner, leases, CodeLeaseReleaseFailed)
		return err
	}
	return nil
}

func riskRequest(req Request, candidate closeCandidate, qty string, account adapter.PortfolioSnapshot) orderrisk.ReviewRequest {
	factsQty := qty
	qtyFloat := decimalFloat(factsQty)
	return orderrisk.ReviewRequest{
		PortfolioID: req.PortfolioID, VenueID: candidate.resolved.Target.VenueID, UserID: req.UserID,
		SessionID: req.SessionID, Environment: int32(candidate.resolved.Environment),
		Exchange: int32(candidate.resolved.Target.Exchange), Market: int32(candidate.resolved.Target.Market),
		Symbol: candidate.resolved.Target.Symbol, Side: "SELL", Qty: qtyFloat, QtyDecimal: factsQty,
		MarkPriceDecimal: "", SpotRiskSnapshotID: candidate.resolved.SpotRiskSnapshotID,
		Credential: candidate.resolved.Credential, OrderType: "MARKET", ReduceOnly: true,
	}
}

func riskSnapshot(account adapter.PortfolioSnapshot) orderrisk.Snapshot {
	out := orderrisk.Snapshot{Balances: make([]orderrisk.Balance, 0, len(account.Balances))}
	for _, balance := range account.Balances {
		out.Balances = append(out.Balances, orderrisk.Balance{
			Asset: normalizeAsset(balance.Asset), Available: balance.AvailableBalance, Locked: balance.Locked,
			AvailableDecimal: strings.TrimSpace(balance.AvailableDecimal), LockedDecimal: strings.TrimSpace(balance.LockedDecimal),
		})
	}
	return out
}

func validateFreshFacts(candidate closeCandidate, facts orderrisk.SpotRiskFacts) error {
	rule := facts.Metadata
	if normalizeSymbol(rule.Symbol) != candidate.resolved.Target.Symbol || normalizeAsset(rule.BaseAsset) != candidate.key.BaseAsset || !strings.EqualFold(strings.TrimSpace(rule.QuoteAsset), "USDT") {
		return &CloseError{Code: CodeFactsUnavailable, Message: "fresh Spot risk facts changed the fenced symbol route"}
	}
	return validateRule(rule)
}

func validateRule(rule adapter.SpotSymbolRule) error {
	if normalizeSymbol(rule.Symbol) == "" || normalizeAsset(rule.BaseAsset) == "" || !strings.EqualFold(strings.TrimSpace(rule.QuoteAsset), "USDT") {
		return &CloseError{Code: CodeFactsUnavailable, Message: "Spot symbol metadata is incomplete or not USDT quoted"}
	}
	if !strings.EqualFold(strings.TrimSpace(rule.Status), "TRADING") || !rule.SpotTradingAllowed || !containsFold(rule.OrderTypes, "MARKET") {
		return &CloseError{Code: CodeFactsUnavailable, Message: "Spot symbol is not eligible for MARKET trading"}
	}
	return nil
}

func strictRule(snapshot adapter.SpotSymbolRulesSnapshot, symbol string) (adapter.SpotSymbolRule, error) {
	symbol = normalizeSymbol(symbol)
	rule, ok := snapshot.RulesBySymbol[symbol]
	if !ok || normalizeSymbol(rule.Symbol) != symbol {
		return adapter.SpotSymbolRule{}, &CloseError{Code: CodeFactsUnavailable, Message: "Spot symbol metadata is missing"}
	}
	if err := validateRule(rule); err != nil {
		return adapter.SpotSymbolRule{}, err
	}
	return rule, nil
}

func validateAccountRoute(key routeKey, req Request, snapshot adapter.PortfolioSnapshot) error {
	if snapshot.UserID != 0 && snapshot.UserID != req.UserID {
		return &CloseError{Code: CodeRouteMismatch, Message: "Spot account belongs to another user"}
	}
	if snapshot.PortfolioID != 0 && snapshot.PortfolioID != req.PortfolioID {
		return &CloseError{Code: CodeRouteMismatch, Message: "Spot account belongs to another Portfolio"}
	}
	if snapshot.VenueID != 0 && snapshot.VenueID != key.VenueID {
		return &CloseError{Code: CodeRouteMismatch, Message: "Spot account belongs to another Venue"}
	}
	if snapshot.Exchange != 0 && snapshot.Exchange != key.Exchange || snapshot.Environment != 0 && snapshot.Environment != key.Environment || snapshot.Market != 0 && snapshot.Market != key.Market {
		return &CloseError{Code: CodeRouteMismatch, Message: "Spot account route identity changed"}
	}
	return nil
}

func exactAssetBalance(snapshot adapter.PortfolioSnapshot, asset string) (string, string, error) {
	asset = normalizeAsset(asset)
	for _, balance := range snapshot.Balances {
		if normalizeAsset(balance.Asset) != asset {
			continue
		}
		free := strings.TrimSpace(balance.AvailableDecimal)
		if free == "" {
			free = strconv.FormatFloat(balance.AvailableBalance, 'f', -1, 64)
		}
		locked := strings.TrimSpace(balance.LockedDecimal)
		if locked == "" {
			locked = strconv.FormatFloat(balance.Locked, 'f', -1, 64)
		}
		if _, err := parseUnsignedDecimal(free); err != nil {
			return "", "", fmt.Errorf("invalid %s free balance", asset)
		}
		if _, err := parseUnsignedDecimal(locked); err != nil {
			return "", "", fmt.Errorf("invalid %s locked balance", asset)
		}
		return free, locked, nil
	}
	return "0", "0", nil
}

func parseUnsignedDecimal(raw string) (*big.Rat, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") || strings.ContainsAny(raw, "eE") {
		return nil, errors.New("invalid unsigned decimal")
	}
	value, ok := new(big.Rat).SetString(raw)
	if !ok || value.Sign() < 0 {
		return nil, errors.New("invalid unsigned decimal")
	}
	return value, nil
}

func decimalIsZero(raw string) bool {
	value, err := parseUnsignedDecimal(raw)
	return err == nil && value.Sign() == 0
}

func decimalFloat(raw string) float64 {
	value, err := parseUnsignedDecimal(raw)
	if err != nil {
		return 0
	}
	result, _ := value.Float64()
	return result
}

func decimalsEqual(a, b string) bool {
	left, leftErr := parseUnsignedDecimal(a)
	right, rightErr := parseUnsignedDecimal(b)
	return leftErr == nil && rightErr == nil && left.Cmp(right) == 0
}

func protoOrderState(order *orderv1.ExchangeOrderEntry) adapter.OrderState {
	if order == nil {
		return adapter.OrderState{}
	}
	return adapter.OrderState{
		ExchangeOrderID: order.GetExchangeOrderId(), ClientOrderID: order.GetClientOrderId(), Symbol: order.GetSymbol(),
		Status: order.GetStatus(), OrigQty: order.GetOrigQty(), OrigQtyDecimal: order.GetOrigQtyDecimal(),
		ExecutedQty: order.GetExecutedQty(), ExecutedQtyDecimal: order.GetExecutedQtyDecimal(),
		RemainingQty: order.GetRemainingQty(), RemainingQtyDecimal: order.GetRemainingQtyDecimal(),
		AvgPrice: order.GetAvgPrice(), AvgPriceDecimal: order.GetAvgPriceDecimal(),
		CumulativeQuoteQtyDecimal: order.GetCumulativeQuoteQtyDecimal(),
	}
}

func validateTerminalFill(state adapter.OrderState, planned string) error {
	if !strings.EqualFold(strings.TrimSpace(state.Status), "FILLED") {
		return fmt.Errorf("terminal Spot close order status=%s, want FILLED", strings.TrimSpace(state.Status))
	}
	executed := strings.TrimSpace(state.ExecutedQtyDecimal)
	if executed == "" {
		executed = strconv.FormatFloat(state.ExecutedQty, 'f', -1, 64)
	}
	remaining := strings.TrimSpace(state.RemainingQtyDecimal)
	if remaining == "" {
		remaining = strconv.FormatFloat(state.RemainingQty, 'f', -1, 64)
	}
	if !decimalsEqual(executed, planned) || !decimalIsZero(remaining) {
		return fmt.Errorf("terminal Spot close quantity executed=%s remaining=%s planned=%s", executed, remaining, planned)
	}
	return nil
}

func isTerminalOrderStatus(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED":
		return true
	default:
		return false
	}
}

func venueSnapshotFromAdapter(snapshot adapter.PortfolioSnapshot) *portfoliov1.VenueSnapshot {
	out := &portfoliov1.VenueSnapshot{
		VenueId: snapshot.VenueID, Exchange: int32(snapshot.Exchange), Environment: int32(snapshot.Environment), Market: int32(snapshot.Market),
		TotalValue: snapshot.TotalValue, WalletBalance: snapshot.WalletBalance, AvailableBalance: snapshot.AvailableBalance,
		UpdatedAt: timestamppb.New(snapshot.UpdatedAt),
		Wallet:    &portfoliov1.PortfolioWalletState{Environment: int32(snapshot.Environment), UpdatedAt: timestamppb.New(snapshot.UpdatedAt), Spot: &portfoliov1.SpotWallet{}},
	}
	for _, balance := range snapshot.Balances {
		free, locked, _ := exactBalanceEntry(balance)
		out.Balances = append(out.Balances, &portfoliov1.BalanceEntry{
			Asset: normalizeAsset(balance.Asset), WalletBalance: balance.WalletBalance, AvailableBalance: balance.AvailableBalance,
			Locked: balance.Locked, ValueUsdt: balance.ValueUSDT, AvailableDecimal: free,
			LockedDecimal: locked, WalletDecimal: strings.TrimSpace(balance.WalletDecimal),
		})
		out.Wallet.Spot.Assets = append(out.Wallet.Spot.Assets, &portfoliov1.SpotAsset{
			Asset: normalizeAsset(balance.Asset), Free: decimalFloat(free), Locked: decimalFloat(locked),
			FreeDecimal: free, LockedDecimal: locked,
		})
	}
	return out
}

func exactBalanceEntry(balance adapter.BalanceEntry) (string, string, error) {
	free := strings.TrimSpace(balance.AvailableDecimal)
	if free == "" {
		free = strconv.FormatFloat(balance.AvailableBalance, 'f', -1, 64)
	}
	locked := strings.TrimSpace(balance.LockedDecimal)
	if locked == "" {
		locked = strconv.FormatFloat(balance.Locked, 'f', -1, 64)
	}
	_, freeErr := parseUnsignedDecimal(free)
	_, lockedErr := parseUnsignedDecimal(locked)
	if freeErr != nil || lockedErr != nil {
		return "", "", errors.New("invalid exact Spot balance")
	}
	return free, locked, nil
}

func hashRequest(req Request, targets []Target) (string, error) {
	payload := struct {
		UserID      int64    `json:"user_id"`
		PortfolioID int64    `json:"portfolio_id"`
		StrategyID  int64    `json:"strategy_id"`
		SessionID   string   `json:"session_id"`
		Targets     []Target `json:"targets"`
	}{req.UserID, req.PortfolioID, req.StrategyID, strings.TrimSpace(req.SessionID), targets}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func deterministicOrderIdentities(owner Owner, key LeaseKey) (string, string) {
	raw := fmt.Sprintf("spot-close-v1|%s|%s|%d|%d|%d|%s", owner.SessionID, owner.OperationID, key.VenueID, key.Exchange, key.Market, key.BaseAsset)
	sum := sha256.Sum256([]byte(raw))
	encoded := hex.EncodeToString(sum[:])
	return "spot-close-" + encoded[:32], "hsc_" + encoded[:28]
}

func metadataRequest(key routeKey, resolved ResolvedTarget, symbols []string) adapter.SpotSymbolRulesSnapshotRequest {
	return adapter.SpotSymbolRulesSnapshotRequest{
		VenueID: key.VenueID, Exchange: key.Exchange, Environment: key.Environment, Market: key.Market,
		Credential: resolved.Credential, Symbols: symbols,
	}
}

func accountRequest(key routeKey, resolved ResolvedTarget, symbols []string, req Request) adapter.PortfolioSnapshotRequest {
	return adapter.PortfolioSnapshotRequest{
		UserID: req.UserID, PortfolioID: req.PortfolioID, VenueID: key.VenueID,
		Exchange: key.Exchange, Environment: key.Environment, Market: key.Market,
		Credential: resolved.Credential, Symbols: symbols,
	}
}

func groupResolvedTargets(items []ResolvedTarget) map[routeKey][]ResolvedTarget {
	out := make(map[routeKey][]ResolvedTarget)
	for _, item := range items {
		key := routeKeyFor(item)
		out[key] = append(out[key], item)
	}
	return out
}

func groupCandidates(items []closeCandidate) map[routeKey][]closeCandidate {
	out := make(map[routeKey][]closeCandidate)
	for _, item := range items {
		key := routeKeyFor(item.resolved)
		out[key] = append(out[key], item)
	}
	return out
}

func routeKeyFor(item ResolvedTarget) routeKey {
	return routeKey{VenueID: item.Target.VenueID, Exchange: item.Target.Exchange, Environment: item.Environment, Market: item.Target.Market}
}

func resolvedSymbols(items []ResolvedTarget) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.Target.Symbol)
	}
	return uniqueSortedStrings(out)
}

func candidateSymbols(items []closeCandidate) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.resolved.Target.Symbol)
	}
	return uniqueSortedStrings(out)
}

func uniqueSortedStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = normalizeSymbol(value)
		if value == "" {
			continue
		}
		if _, duplicate := seen[value]; duplicate {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func candidateShells(candidates []closeCandidate) []TargetPlan {
	out := make([]TargetPlan, 0, len(candidates))
	for _, item := range candidates {
		out = append(out, TargetPlan{Target: item.resolved.Target, BaseAsset: item.key.BaseAsset, Status: StatusPlanning})
	}
	return out
}

func candidateLeaseKeys(candidates []closeCandidate) []LeaseKey {
	out := make([]LeaseKey, 0, len(candidates))
	for _, item := range candidates {
		out = append(out, item.key)
	}
	return out
}

func replaceCandidate(items []closeCandidate, replacement closeCandidate) {
	for index := range items {
		if items[index].key == replacement.key {
			items[index] = replacement
			return
		}
	}
}

func firstCandidate(items []closeCandidate) closeCandidate {
	if len(items) == 0 {
		return closeCandidate{}
	}
	return items[0]
}

func targetResult(plan TargetPlan, status, code, message string) TargetResult {
	return TargetResult{
		Target: plan.Target, BaseAsset: plan.BaseAsset, PlannedQtyDecimal: plan.PlannedQtyDecimal,
		OrderID: plan.OrderID, Status: status, Code: code, Message: message,
	}
}

func appendFailureResults(prefix []TargetResult, plans []TargetPlan, code, message string) []TargetResult {
	out := append([]TargetResult(nil), prefix...)
	for _, plan := range plans {
		out = append(out, targetResult(plan, StatusUnattempted, code, message))
	}
	return out
}

func classifyPlanningViolation(code string) string {
	switch strings.ToUpper(strings.TrimSpace(code)) {
	case "SPOT_LOT_SIZE", "SPOT_MARKET_LOT_SIZE", "SPOT_MIN_NOTIONAL", "SPOT_NOTIONAL", "SPOT_ASSET_PRECISION", "SPOT_MAX_ASSET":
		return CodeDust
	default:
		return CodeFactsUnavailable
	}
}

func closeErrorCode(err error, fallback string) string {
	var typed *CloseError
	if errors.As(err, &typed) && strings.TrimSpace(typed.Code) != "" {
		return typed.Code
	}
	if errors.Is(err, ErrOperationConflict) {
		return CodeOperationConflict
	}
	if errors.Is(err, ErrLeaseConflict) {
		return CodeLeaseConflict
	}
	for _, code := range []string{CodeTargetUndeclared, CodeRouteMismatch, CodeLeaseConflict, CodeOperationConflict} {
		if strings.Contains(err.Error(), code) {
			return code
		}
	}
	return fallback
}

func failedResult(req Request, code string) Result {
	return Result{Status: ResultStopFailed, Code: code, OperationID: strings.TrimSpace(req.OperationID)}
}

func cloneResult(value Result) Result {
	value.Results = append([]TargetResult(nil), value.Results...)
	value.FinalSnapshots = append([]*portfoliov1.VenueSnapshot(nil), value.FinalSnapshots...)
	return value
}

func normalizeTarget(value Target) Target {
	value.Symbol = normalizeSymbol(value.Symbol)
	return value
}

func normalizeSymbol(value string) string { return strings.ToUpper(strings.TrimSpace(value)) }
func normalizeAsset(value string) string  { return strings.ToUpper(strings.TrimSpace(value)) }

func sortTargets(values []Target) {
	sort.Slice(values, func(i, j int) bool {
		if values[i].VenueID != values[j].VenueID {
			return values[i].VenueID < values[j].VenueID
		}
		if values[i].Exchange != values[j].Exchange {
			return values[i].Exchange < values[j].Exchange
		}
		if values[i].Market != values[j].Market {
			return values[i].Market < values[j].Market
		}
		return values[i].Symbol < values[j].Symbol
	})
}

func lessLeaseKey(left, right LeaseKey) bool {
	if left.VenueID != right.VenueID {
		return left.VenueID < right.VenueID
	}
	if left.Exchange != right.Exchange {
		return left.Exchange < right.Exchange
	}
	if left.Market != right.Market {
		return left.Market < right.Market
	}
	return left.BaseAsset < right.BaseAsset
}

func lessRouteKey(left, right routeKey) bool {
	if left.VenueID != right.VenueID {
		return left.VenueID < right.VenueID
	}
	if left.Exchange != right.Exchange {
		return left.Exchange < right.Exchange
	}
	if left.Environment != right.Environment {
		return left.Environment < right.Environment
	}
	return left.Market < right.Market
}

func containsFold(values []string, want string) bool {
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), want) {
			return true
		}
	}
	return false
}

func nonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
