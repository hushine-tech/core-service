package spotclose

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
)

func TestSpotWalletSourceRejectsDisplayOnlyBalances(t *testing.T) {
	displayOnly := adapter.BalanceEntry{
		Asset: "BTC", AvailableBalance: 0.01, Locked: 0.002,
	}
	if _, _, err := exactAssetBalance(adapter.PortfolioSnapshot{Balances: []adapter.BalanceEntry{displayOnly}}, "BTC"); err == nil {
		t.Fatal("Spot close exact asset lookup accepted display-only balances")
	}
	if _, _, err := exactBalanceEntry(displayOnly); err == nil {
		t.Fatal("Spot close proto projection accepted display-only balances")
	}
	if _, err := riskSnapshot(adapter.PortfolioSnapshot{Balances: []adapter.BalanceEntry{displayOnly}}); err == nil {
		t.Fatal("Spot close risk snapshot accepted display-only balances")
	}
	if _, err := venueSnapshotFromAdapter(adapter.PortfolioSnapshot{Balances: []adapter.BalanceEntry{displayOnly}}); err == nil {
		t.Fatal("Spot close Venue snapshot silently projected display-only balances")
	}
}

func TestBacktestReplayRejectsMissingOrInvalidExactSpotBalances(t *testing.T) {
	tests := []struct {
		name    string
		balance adapter.BalanceEntry
	}{
		{name: "missing exact values", balance: adapter.BalanceEntry{Asset: "BTC", AvailableBalance: 1, Locked: 2}},
		{name: "blank free", balance: adapter.BalanceEntry{Asset: "BTC", AvailableDecimal: " ", LockedDecimal: "0"}},
		{name: "invalid free", balance: adapter.BalanceEntry{Asset: "BTC", AvailableDecimal: "invalid", LockedDecimal: "0"}},
		{name: "negative free", balance: adapter.BalanceEntry{Asset: "BTC", AvailableDecimal: "-1", LockedDecimal: "0"}},
		{name: "blank locked", balance: adapter.BalanceEntry{Asset: "BTC", AvailableDecimal: "1", LockedDecimal: " "}},
		{name: "invalid locked", balance: adapter.BalanceEntry{Asset: "BTC", AvailableDecimal: "1", LockedDecimal: "invalid"}},
		{name: "negative locked", balance: adapter.BalanceEntry{Asset: "BTC", AvailableDecimal: "1", LockedDecimal: "-1"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := adapter.PortfolioSnapshot{Balances: []adapter.BalanceEntry{tc.balance}}
			if err := adjustSnapshotAvailable(&snapshot, "BTC", new(big.Rat)); err == nil {
				t.Fatalf("Backtest replay accepted non-canonical balance: %+v", tc.balance)
			}
		})
	}
}

func TestPlannerSendsNoOrdersWhenAnySpotTargetIsLocked(t *testing.T) {
	deps, placer, store := validDependencies()
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0"), asset("ETH", "1", "0.10")),
	}}

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT", "ETHUSDT"))
	if err == nil || result.Code != CodeLockedBalance {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 0 {
		t.Fatalf("orders sent before plan completed: %#v", placer.requests)
	}
	if len(store.leases) != 0 {
		t.Fatalf("safe preplan failure did not release leases: %#v", store.leases)
	}
}

func TestPlannerPlansAllTargetsThenClosesInDeterministicOrder(t *testing.T) {
	deps, placer, store := validDependencies()
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0"), asset("ETH", "1.00000000", "0"), asset("BNB", "2", "0"), asset("USDT", "50", "0")),
		spotAccount(asset("BTC", "0", "0"), asset("ETH", "0", "0"), asset("BNB", "2", "0"), asset("USDT", "50", "0")),
	}}

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("ETHUSDT", "BTCUSDT"))
	if err != nil {
		t.Fatalf("Close() error = %v result=%#v", err, result)
	}
	if result.Status != ResultStopped || result.Code != "" || len(result.FinalSnapshots) != 1 {
		t.Fatalf("result=%#v", result)
	}
	if len(placer.requests) != 2 || placer.requests[0].GetSymbol() != "BTCUSDT" || placer.requests[1].GetSymbol() != "ETHUSDT" {
		t.Fatalf("order sequence=%#v", placer.requests)
	}
	if placer.requests[0].GetQtyDecimal() != "0.01000000" || placer.requests[1].GetQtyDecimal() != "1.00000000" {
		t.Fatalf("planned quantities=%q,%q", placer.requests[0].GetQtyDecimal(), placer.requests[1].GetQtyDecimal())
	}
	if !placer.requests[0].GetReduceOnly() || !placer.requests[1].GetReduceOnly() {
		t.Fatal("close orders must use platform reduce_only semantics")
	}
	if len(store.leases) != 0 {
		t.Fatalf("successful close did not release leases: %#v", store.leases)
	}
}

func TestPlannerRebuildsBacktestFinalSnapshotFromDurableFills(t *testing.T) {
	deps, placer, _ := validDependencies()
	deps.Resolver = &fixedResolver{backtest: true}
	unchanged := spotAccountForEnvironment(domain.EnvironmentBacktest,
		asset("BTC", "0.01000000", "0"),
		asset("USDT", "100.00000000", "0"),
	)
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{unchanged, unchanged}}
	filled := &orderv1.ResolveOrderAttemptResponse{
		IntentId: "durable-intent", AttemptId: "durable-attempt", AttemptStatus: "ACCEPTED",
		Order: &orderv1.ExchangeOrderEntry{
			OrderId: "order-BTCUSDT", ExchangeOrderId: "exchange-BTCUSDT",
			PortfolioId: 8, VenueId: 10, Environment: int32(domain.EnvironmentBacktest),
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
			SessionId: "session-1", Symbol: "BTCUSDT", Side: "SELL", Status: "FILLED",
			OrigQtyDecimal: "0.01000000", ExecutedQtyDecimal: "0.01000000",
			RemainingQtyDecimal: "0", CumulativeQuoteQtyDecimal: "500.00000000",
		},
		FillDeltas: []*orderv1.OrderFillEntry{{
			OrderId: "order-BTCUSDT", ExchangeOrderId: "exchange-BTCUSDT", ExchangeTradeId: "trade-BTCUSDT",
			PortfolioId: 8, VenueId: 10, Environment: int32(domain.EnvironmentBacktest),
			Exchange: int32(domain.ExchangeBinance), Market: int32(domain.MarketSpot),
			SessionId: "session-1", Symbol: "BTCUSDT", Side: "SELL",
			QtyDecimal: "0.01000000", FillPriceDecimal: "50000.00000000",
			QuoteQtyDecimal: "500.00000000", FeeDecimal: "0.50000000", FeeAsset: "USDT",
		}},
	}
	deps.AttemptResolver = &scriptedAttemptResolver{responses: []*orderv1.ResolveOrderAttemptResponse{filled}}

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT"))
	if err != nil || result.Status != ResultStopped {
		t.Fatalf("result=%#v err=%v orders=%d", result, err, len(placer.requests))
	}
	if len(result.FinalSnapshots) != 1 {
		t.Fatalf("final snapshots=%d", len(result.FinalSnapshots))
	}
	balances := result.FinalSnapshots[0].GetBalances()
	if got := protoBalance(balances, "BTC"); got.GetAvailableDecimal() != "0" || got.GetLockedDecimal() != "0" {
		t.Fatalf("BTC balance=%+v", got)
	}
	if got := protoBalance(balances, "USDT"); got.GetAvailableDecimal() != "599.5" || got.GetLockedDecimal() != "0" {
		t.Fatalf("USDT balance=%+v", got)
	}
}

func TestPlannerMergesDuplicateVenueBaseTargetsIntoOneSell(t *testing.T) {
	deps, placer, _ := validDependencies()
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}

	request := closeRequest("BTCUSDT", "BTCUSDT")
	result, err := NewPlanner(deps).Close(context.Background(), request)
	if err != nil || result.Status != ResultStopped {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 1 || len(result.Results) != 1 {
		t.Fatalf("orders=%d results=%#v", len(placer.requests), result.Results)
	}
}

func TestPlannerZeroBalanceIsAlreadyClosedAndDoesNotPlaceOrder(t *testing.T) {
	deps, placer, store := validDependencies()
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT"))
	if err != nil || result.Status != ResultStopped || len(result.Results) != 1 || result.Results[0].Status != StatusAlreadyClosed {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 0 || len(store.leases) != 0 {
		t.Fatalf("placer=%d leases=%#v", len(placer.requests), store.leases)
	}
}

func TestPlannerMidFlightFailureIsDurableAndReconciliationRequired(t *testing.T) {
	deps, placer, store := validDependencies()
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0"), asset("ETH", "1.00000000", "0")),
	}}
	placer.errAt = 2
	placer.err = errors.New("exchange unavailable")
	reconciler := &recordingReconciler{}
	deps.Reconciler = reconciler

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT", "ETHUSDT"))
	if err == nil || result.Status != ResultStopFailed || !result.ReconciliationRequired || result.ReconciliationRunID == "" {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 2 || reconciler.beginCalls != 1 || reconciler.completeCalls != 1 {
		t.Fatalf("placer=%d reconciler=%+v", len(placer.requests), reconciler)
	}
	if len(store.leases) == 0 {
		t.Fatal("ambiguous mid-flight failure released the admission fence")
	}
	if !store.blocked {
		t.Fatal("ambiguous mid-flight failure did not persist an operator-blocking fence")
	}
}

func TestPlannerReadsEveryMutableFactOnlyAfterAllLeasesAreHeld(t *testing.T) {
	deps, _, _ := validDependencies()
	held := false
	deps.AfterLeaseAcquire = func() { held = true }
	deps.Metadata = &checkingMetadataReader{held: &held, allowBeforeLease: true, rules: defaultRules()}
	deps.Facts = &checkingFactsReader{held: &held, facts: defaultFacts()}
	deps.Account = &checkingAccountReader{held: &held, snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}

	if _, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT")); err != nil {
		t.Fatal(err)
	}
}

func TestPlannerFinalResidualFailsAndKeepsFenceForRepair(t *testing.T) {
	deps, _, store := validDependencies()
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0")),
		spotAccount(asset("BTC", "0.00001000", "0")),
	}}
	deps.Reconciler = &recordingReconciler{}

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT"))
	if err == nil || result.Code != CodeResidualBalance || !result.ReconciliationRequired {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(store.leases) == 0 {
		t.Fatal("residual account state released the admission fence")
	}
	if !store.blocked {
		t.Fatal("residual account state did not persist an operator-blocking fence")
	}
}

func TestPlannerReplaysCompletedOperationAndRejectsConflictingReuse(t *testing.T) {
	deps, placer, _ := validDependencies()
	account := &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}
	deps.Account = account
	planner := NewPlanner(deps)
	request := closeRequest("BTCUSDT")

	first, err := planner.Close(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := planner.Close(context.Background(), request)
	if err != nil || second.Status != first.Status || len(placer.requests) != 1 {
		t.Fatalf("first=%#v second=%#v err=%v calls=%d", first, second, err, len(placer.requests))
	}
	conflict := request
	conflict.Targets = []Target{{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Symbol: "ETHUSDT"}}
	result, err := planner.Close(context.Background(), conflict)
	if err == nil || result.Code != CodeOperationConflict || len(placer.requests) != 1 {
		t.Fatalf("result=%#v err=%v calls=%d", result, err, len(placer.requests))
	}
}

func TestPlannerReleaseCASFailureReturnsBlockingFailure(t *testing.T) {
	deps, _, store := validDependencies()
	store.releaseErr = errors.New("generation changed")
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}

	result, err := NewPlanner(deps).Close(context.Background(), closeRequest("BTCUSDT"))
	if err == nil || result.Code != CodeLeaseReleaseFailed || !store.blocked {
		t.Fatalf("result=%#v err=%v store=%+v", result, err, store)
	}
}

func TestPlannerRestartRecoversSubmittedFillWithoutSecondSell(t *testing.T) {
	deps, placer, store := validDependencies()
	request := closeRequest("BTCUSDT")
	seedInFlightTarget(t, store, request, StatusSubmitted)
	deps.AttemptResolver = &scriptedAttemptResolver{responses: []*orderv1.ResolveOrderAttemptResponse{{
		IntentId: "seed-intent", AttemptId: "seed-attempt", AttemptStatus: "ACCEPTED", ClientOrderId: "seed-client",
		Order: &orderv1.ExchangeOrderEntry{
			OrderId: "seed-order", ExchangeOrderId: "seed-exchange-order", Symbol: "BTCUSDT",
			Status: "FILLED", OrigQtyDecimal: "0.01000000", ExecutedQtyDecimal: "0.01000000", RemainingQtyDecimal: "0",
		},
	}}}
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}

	result, err := NewPlanner(deps).Close(context.Background(), request)
	if err != nil || result.Status != ResultStopped || len(result.Results) != 1 || result.Results[0].Status != "FILLED" {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 0 {
		t.Fatalf("restart issued a duplicate SELL: %#v", placer.requests)
	}
}

func TestPlannerRestartDoesNotResendSendingTargetWithoutNewFence(t *testing.T) {
	deps, placer, store := validDependencies()
	request := closeRequest("BTCUSDT")
	seedInFlightTarget(t, store, request, StatusSending)
	deps.AttemptResolver = &scriptedAttemptResolver{responses: []*orderv1.ResolveOrderAttemptResponse{{
		IntentId: "seed-intent", AttemptStatus: "FAILED", ClientOrderId: "seed-client",
		ErrorMessage: "attempt not found; no local execution record exists",
	}}}

	result, err := NewPlanner(deps).Close(context.Background(), request)
	if err == nil || result.Code != CodeLeaseConflict {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 0 {
		t.Fatalf("unfenced restart issued a duplicate SELL: %#v", placer.requests)
	}
}

func TestPlannerRestartAfterLeaseFenceRetriesAuthoritativeAbsenceOnce(t *testing.T) {
	deps, placer, store := validDependencies()
	request := closeRequest("BTCUSDT")
	seedInFlightTarget(t, store, request, StatusSending)
	store.expireLeases = true
	deps.AttemptResolver = &scriptedAttemptResolver{responses: []*orderv1.ResolveOrderAttemptResponse{{
		IntentId: "seed-intent", AttemptStatus: "FAILED", ClientOrderId: "seed-client",
		ErrorMessage: "attempt not found; no local execution record exists",
	}}}
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}

	result, err := NewPlanner(deps).Close(context.Background(), request)
	if err != nil || result.Status != ResultStopped {
		t.Fatalf("result=%#v err=%v", result, err)
	}
	if len(placer.requests) != 1 || placer.requests[0].GetIntentId() != "seed-intent" {
		t.Fatalf("retry requests=%#v", placer.requests)
	}
}

func TestPlannerConcurrentDuplicateCannotIssueSecondSell(t *testing.T) {
	deps, _, _ := validDependencies()
	placer := newBlockingPlacer()
	deps.Placer = placer
	deps.AttemptResolver = &scriptedAttemptResolver{responses: []*orderv1.ResolveOrderAttemptResponse{{
		IntentId: "spot-close-in-flight", AttemptStatus: "FAILED",
		ErrorMessage: "attempt not found; no local execution record exists",
	}}}
	deps.Account = &concurrentAccountReader{
		planning: spotAccount(asset("BTC", "0.01000000", "0")),
		final:    spotAccount(asset("BTC", "0", "0")),
	}
	planner := NewPlanner(deps)
	request := closeRequest("BTCUSDT")
	type closeOutcome struct {
		result Result
		err    error
	}
	firstDone := make(chan closeOutcome, 1)
	go func() {
		result, err := planner.Close(context.Background(), request)
		firstDone <- closeOutcome{result: result, err: err}
	}()
	<-placer.entered

	second, secondErr := planner.Close(context.Background(), request)
	if secondErr == nil || second.Code != CodeLeaseConflict {
		t.Fatalf("second result=%#v err=%v", second, secondErr)
	}
	if placer.calls() != 1 {
		t.Fatalf("duplicate exchange calls=%d", placer.calls())
	}
	close(placer.release)
	first := <-firstDone
	if first.err != nil || first.result.Status != ResultStopped {
		t.Fatalf("first result=%#v err=%v", first.result, first.err)
	}
}

func TestPlannerLeaseConflictCanRetrySameOperationAfterFenceClears(t *testing.T) {
	deps, placer, store := validDependencies()
	request := closeRequest("BTCUSDT")
	foreign := Owner{SessionID: "other-session", OperationID: "other-stop"}
	key := LeaseKey{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, BaseAsset: "BTC"}
	if _, _, err := store.CreateOrLoadOperation(context.Background(), Operation{
		Owner: foreign, UserID: 70, PortfolioID: 80, StrategyID: 90, RequestHash: "foreign",
		Targets: []TargetPlan{{Target: request.Targets[0], BaseAsset: "BTC", Status: StatusPlanning}},
	}); err != nil {
		t.Fatal(err)
	}
	foreignLeases, err := store.AcquireLeases(context.Background(), foreign, []LeaseKey{key}, time.Now().UTC().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	first, firstErr := NewPlanner(deps).Close(context.Background(), request)
	if firstErr == nil || first.Code != CodeLeaseConflict {
		t.Fatalf("first result=%#v err=%v", first, firstErr)
	}
	if stored := store.operations[Owner{SessionID: request.SessionID, OperationID: request.OperationID}]; stored.FinalResult != nil {
		t.Fatalf("temporary lease conflict became final: %#v", stored.FinalResult)
	}
	if err := store.ReleaseLeases(context.Background(), foreign, foreignLeases); err != nil {
		t.Fatal(err)
	}
	deps.Account = &scriptedAccountReader{snapshots: []adapter.PortfolioSnapshot{
		spotAccount(asset("BTC", "0.01000000", "0")),
		spotAccount(asset("BTC", "0", "0")),
	}}
	second, secondErr := NewPlanner(deps).Close(context.Background(), request)
	if secondErr != nil || second.Status != ResultStopped || len(placer.requests) != 1 {
		t.Fatalf("second result=%#v err=%v orders=%d", second, secondErr, len(placer.requests))
	}
}

func seedInFlightTarget(t *testing.T, store *memoryOperationStore, request Request, status string) {
	t.Helper()
	owner := Owner{SessionID: request.SessionID, OperationID: request.OperationID}
	target := normalizeTarget(request.Targets[0])
	hash, err := hashRequest(request, []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	plan := TargetPlan{
		Target: target, BaseAsset: "BTC", PlannedQtyDecimal: "0.01000000", Status: StatusPlanned,
		IntentID: "seed-intent", ClientOrderID: "seed-client",
	}
	if _, _, err := store.CreateOrLoadOperation(context.Background(), Operation{
		Owner: owner, UserID: request.UserID, PortfolioID: request.PortfolioID, StrategyID: request.StrategyID,
		RequestHash: hash, Phase: StatusPlanning, Status: StatusPlanning,
		Targets: []TargetPlan{{Target: target, BaseAsset: "BTC", Status: StatusPlanning}},
	}); err != nil {
		t.Fatal(err)
	}
	leases, err := store.AcquireLeases(context.Background(), owner, []LeaseKey{{
		VenueID: target.VenueID, Exchange: target.Exchange, Market: target.Market, BaseAsset: "BTC",
	}}, time.Now().UTC().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	plan.LeaseGeneration = leases[0].Generation
	if err := store.PersistPlan(context.Background(), owner, []TargetPlan{plan}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ClaimTarget(context.Background(), owner, leases[0].Key); err != nil {
		t.Fatal(err)
	}
	if status == StatusSubmitted {
		if err := store.RecordSubmission(context.Background(), owner, leases[0].Key, Submission{
			AttemptID: "seed-attempt", OrderID: "seed-order", ExchangeOrderID: "seed-exchange-order", Status: "NEW",
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func validDependencies() (Dependencies, *recordingPlacer, *memoryOperationStore) {
	store := newMemoryOperationStore()
	placer := &recordingPlacer{}
	return Dependencies{
		Resolver:        &fixedResolver{},
		Metadata:        &checkingMetadataReader{allowBeforeLease: true, rules: defaultRules()},
		Account:         &scriptedAccountReader{},
		Facts:           &checkingFactsReader{facts: defaultFacts()},
		Store:           store,
		Placer:          placer,
		Waiter:          fixedWaiter{},
		AttemptResolver: emptyAttemptResolver{},
		Reconciler:      &recordingReconciler{},
		Now:             func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		LeaseTTL:        time.Minute,
	}, placer, store
}

func closeRequest(symbols ...string) Request {
	targets := make([]Target, 0, len(symbols))
	for _, symbol := range symbols {
		targets = append(targets, Target{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Symbol: symbol})
	}
	return Request{UserID: 7, PortfolioID: 8, StrategyID: 9, SessionID: "session-1", OperationID: "stop-1", Targets: targets}
}

type fixedResolver struct {
	backtest bool
}

func (r *fixedResolver) ResolveSpotCloseTarget(_ context.Context, req Request, target Target) (ResolvedTarget, error) {
	if req.UserID != 7 || req.PortfolioID != 8 || req.StrategyID != 9 || req.SessionID != "session-1" {
		return ResolvedTarget{}, errors.New("ownership mismatch")
	}
	if target.VenueID != 10 || target.Exchange != domain.ExchangeBinance || target.Market != domain.MarketSpot {
		return ResolvedTarget{}, errors.New(CodeRouteMismatch)
	}
	environment := domain.EnvironmentDemo
	if r != nil && r.backtest {
		environment = domain.EnvironmentBacktest
	}
	return ResolvedTarget{Target: target, Environment: environment, Credential: adapter.ParsedCredential{Exchange: domain.ExchangeBinance, Environment: environment}}, nil
}

type checkingMetadataReader struct {
	held             *bool
	allowBeforeLease bool
	rules            map[string]adapter.SpotSymbolRule
}

func (r *checkingMetadataReader) ReadSpotSymbolRulesSnapshot(_ context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	if !r.allowBeforeLease && (r.held == nil || !*r.held) {
		return adapter.SpotSymbolRulesSnapshot{}, errors.New("metadata read before lease")
	}
	rules := make(map[string]adapter.SpotSymbolRule, len(req.Symbols))
	for _, symbol := range req.Symbols {
		rules[symbol] = r.rules[symbol]
	}
	return adapter.SpotSymbolRulesSnapshot{RulesBySymbol: rules, ReadAt: time.Now().UTC(), Environment: req.Environment}, nil
}

type checkingFactsReader struct {
	held  *bool
	facts map[string]orderrisk.SpotRiskFacts
}

func (r *checkingFactsReader) ReadSpotRiskFacts(_ context.Context, req orderrisk.ReviewRequest) (orderrisk.SpotRiskFacts, error) {
	if r.held != nil && !*r.held {
		return orderrisk.SpotRiskFacts{}, errors.New("risk facts read before lease")
	}
	return r.facts[req.Symbol], nil
}

type scriptedAccountReader struct {
	snapshots []adapter.PortfolioSnapshot
	calls     int
}

func (r *scriptedAccountReader) ReadPortfolioSnapshot(context.Context, adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	if len(r.snapshots) == 0 {
		return adapter.PortfolioSnapshot{}, errors.New("unexpected account read")
	}
	index := r.calls
	if index >= len(r.snapshots) {
		index = len(r.snapshots) - 1
	}
	r.calls++
	return r.snapshots[index], nil
}

type checkingAccountReader struct {
	held      *bool
	snapshots []adapter.PortfolioSnapshot
	calls     int
}

func (r *checkingAccountReader) ReadPortfolioSnapshot(ctx context.Context, req adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	if r.held == nil || !*r.held {
		return adapter.PortfolioSnapshot{}, errors.New("account read before lease")
	}
	delegate := scriptedAccountReader{snapshots: r.snapshots, calls: r.calls}
	result, err := delegate.ReadPortfolioSnapshot(ctx, req)
	r.calls = delegate.calls
	return result, err
}

type concurrentAccountReader struct {
	mu       sync.Mutex
	planning adapter.PortfolioSnapshot
	final    adapter.PortfolioSnapshot
	calls    int
}

func (r *concurrentAccountReader) ReadPortfolioSnapshot(context.Context, adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.calls == 1 {
		return r.planning, nil
	}
	return r.final, nil
}

type recordingPlacer struct {
	requests []*orderv1.PlaceOrderRequest
	errAt    int
	err      error
}

func (p *recordingPlacer) PlaceOrder(_ context.Context, req *orderv1.PlaceOrderRequest) (*orderv1.PlaceOrderResponse, error) {
	p.requests = append(p.requests, req)
	if p.errAt > 0 && len(p.requests) == p.errAt {
		return nil, p.err
	}
	return &orderv1.PlaceOrderResponse{
		IntentId: req.GetIntentId(), AttemptId: "attempt-" + req.GetSymbol(), AttemptStatus: "ACCEPTED",
		Order: &orderv1.ExchangeOrderEntry{
			OrderId: "order-" + req.GetSymbol(), ExchangeOrderId: "exchange-" + req.GetSymbol(),
			Symbol: req.GetSymbol(), Side: "SELL", Status: "FILLED",
			OrigQtyDecimal: req.GetQtyDecimal(), ExecutedQtyDecimal: req.GetQtyDecimal(), RemainingQtyDecimal: "0",
		},
	}, nil
}

type blockingPlacer struct {
	mu       sync.Mutex
	requests []*orderv1.PlaceOrderRequest
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func newBlockingPlacer() *blockingPlacer {
	return &blockingPlacer{entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *blockingPlacer) PlaceOrder(_ context.Context, req *orderv1.PlaceOrderRequest) (*orderv1.PlaceOrderResponse, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	p.mu.Unlock()
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return &orderv1.PlaceOrderResponse{
		IntentId: req.GetIntentId(), AttemptId: "attempt-" + req.GetSymbol(), AttemptStatus: "ACCEPTED",
		Order: &orderv1.ExchangeOrderEntry{
			OrderId: "order-" + req.GetSymbol(), ExchangeOrderId: "exchange-" + req.GetSymbol(),
			Symbol: req.GetSymbol(), Side: "SELL", Status: "FILLED",
			OrigQtyDecimal: req.GetQtyDecimal(), ExecutedQtyDecimal: req.GetQtyDecimal(), RemainingQtyDecimal: "0",
		},
	}, nil
}

func (p *blockingPlacer) calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.requests)
}

type fixedWaiter struct{}

func (fixedWaiter) WaitTerminal(_ context.Context, _ adapter.Route, _ string, exchangeOrderID string) (adapter.OrderState, error) {
	return adapter.OrderState{ExchangeOrderID: exchangeOrderID, Status: "FILLED"}, nil
}

type emptyAttemptResolver struct{}

func (emptyAttemptResolver) ResolveOrderAttempt(context.Context, *orderv1.ResolveOrderAttemptRequest) (*orderv1.ResolveOrderAttemptResponse, error) {
	return &orderv1.ResolveOrderAttemptResponse{AttemptStatus: "FAILED"}, nil
}

type scriptedAttemptResolver struct {
	responses []*orderv1.ResolveOrderAttemptResponse
	err       error
	calls     int
}

func (r *scriptedAttemptResolver) ResolveOrderAttempt(context.Context, *orderv1.ResolveOrderAttemptRequest) (*orderv1.ResolveOrderAttemptResponse, error) {
	r.calls++
	if r.err != nil {
		return nil, r.err
	}
	if len(r.responses) == 0 {
		return nil, errors.New("unexpected attempt resolution")
	}
	index := r.calls - 1
	if index >= len(r.responses) {
		index = len(r.responses) - 1
	}
	return r.responses[index], nil
}

type recordingReconciler struct {
	beginCalls    int
	completeCalls int
	beginErr      error
	completeErr   error
}

func (r *recordingReconciler) BeginSpotCloseRun(context.Context, SpotCloseReconciliationRequest) (string, error) {
	r.beginCalls++
	if r.beginErr != nil {
		return "", r.beginErr
	}
	return "reconcile-1", nil
}

func (r *recordingReconciler) CompleteSpotCloseRun(context.Context, string, SpotCloseReconciliationResult) error {
	r.completeCalls++
	return r.completeErr
}

func asset(code, free, locked string) adapter.BalanceEntry {
	return adapter.BalanceEntry{Asset: code, AvailableDecimal: free, LockedDecimal: locked}
}

func spotAccount(assets ...adapter.BalanceEntry) adapter.PortfolioSnapshot {
	return spotAccountForEnvironment(domain.EnvironmentDemo, assets...)
}

func spotAccountForEnvironment(environment domain.Environment, assets ...adapter.BalanceEntry) adapter.PortfolioSnapshot {
	return adapter.PortfolioSnapshot{
		UserID: 7, PortfolioID: 8, VenueID: 10, Exchange: domain.ExchangeBinance,
		Environment: environment, Market: domain.MarketSpot,
		Balances: assets, UpdatedAt: time.Now().UTC(),
	}
}

func protoBalance(items []*portfoliov1.BalanceEntry, asset string) *portfoliov1.BalanceEntry {
	for _, item := range items {
		if item.GetAsset() == asset {
			return item
		}
	}
	return &portfoliov1.BalanceEntry{}
}

func defaultRules() map[string]adapter.SpotSymbolRule {
	return map[string]adapter.SpotSymbolRule{
		"BTCUSDT": spotRule("BTCUSDT", "BTC"),
		"ETHUSDT": spotRule("ETHUSDT", "ETH"),
	}
}

func defaultFacts() map[string]orderrisk.SpotRiskFacts {
	rules := defaultRules()
	return map[string]orderrisk.SpotRiskFacts{
		"BTCUSDT": {Metadata: rules["BTCUSDT"], ReferencePriceDecimal: "50000"},
		"ETHUSDT": {Metadata: rules["ETHUSDT"], ReferencePriceDecimal: "2500"},
	}
}

func spotRule(symbol, base string) adapter.SpotSymbolRule {
	return adapter.SpotSymbolRule{
		Symbol: symbol, Status: "TRADING", BaseAsset: base, QuoteAsset: "USDT",
		BaseAssetPrecision: 8, QuoteAssetPrecision: 8, SpotTradingAllowed: true,
		PermissionSets: [][]string{{"SPOT"}}, OrderTypes: []string{"MARKET", "LIMIT"},
		Filters: []adapter.SymbolFilter{
			{FilterType: "LOT_SIZE", MinQty: "0.00001000", MaxQty: "1000.00000000", StepSize: "0.00001000"},
			{FilterType: "MARKET_LOT_SIZE", MinQty: "0", MaxQty: "0", StepSize: "0"},
			{FilterType: "NOTIONAL", MinNotional: "5", MaxNotional: "10000000", ApplyMinToMarket: true, ApplyMaxToMarket: true},
		},
	}
}

type memoryOperationStore struct {
	mu           sync.Mutex
	operations   map[Owner]Operation
	leases       map[LeaseKey]Lease
	expireLeases bool
	releaseErr   error
	blocked      bool
}

func newMemoryOperationStore() *memoryOperationStore {
	return &memoryOperationStore{operations: map[Owner]Operation{}, leases: map[LeaseKey]Lease{}}
}

func (s *memoryOperationStore) CreateOrLoadOperation(_ context.Context, operation Operation) (Operation, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.operations[operation.Owner]; ok {
		if existing.RequestHash != operation.RequestHash {
			return existing, false, ErrOperationConflict
		}
		return cloneOperation(existing), false, nil
	}
	s.operations[operation.Owner] = cloneOperation(operation)
	return cloneOperation(operation), true, nil
}

func (s *memoryOperationStore) AcquireLeases(_ context.Context, owner Owner, keys []LeaseKey, expiresAt time.Time) ([]Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		if lease, ok := s.leases[key]; ok && lease.Owner != owner {
			return nil, ErrLeaseConflict
		}
	}
	leases := make([]Lease, 0, len(keys))
	for _, key := range keys {
		lease, ok := s.leases[key]
		if !ok {
			lease = Lease{Key: key, Owner: owner, Generation: 1, ExpiresAt: expiresAt, State: "active"}
		} else if s.expireLeases {
			lease.Generation++
			lease.ExpiresAt = expiresAt
			lease.State = "active"
		}
		s.leases[key] = lease
		leases = append(leases, lease)
	}
	return leases, nil
}

func (s *memoryOperationStore) PersistPlan(_ context.Context, owner Owner, plans []TargetPlan) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := s.operations[owner]
	op.Phase = StatusPlanned
	for _, replacement := range plans {
		for index, current := range op.Targets {
			if leaseKeyForPlan(current) != leaseKeyForPlan(replacement) {
				continue
			}
			if current.Status == StatusPlanning || current.Status == StatusPlanned || current.Status == StatusAlreadyClosed {
				op.Targets[index] = replacement
			}
		}
	}
	s.operations[owner] = op
	return nil
}

func (s *memoryOperationStore) ClaimTarget(_ context.Context, owner Owner, key LeaseKey) (TargetPlan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := s.operations[owner]
	for index, plan := range op.Targets {
		if leaseKeyForPlan(plan) != key {
			continue
		}
		if plan.Status == StatusPlanned {
			plan.Status = StatusSending
			op.Targets[index] = plan
			s.operations[owner] = op
			return plan, nil
		}
		return plan, ErrTargetNotClaimable
	}
	return TargetPlan{}, ErrOperationNotFound
}

func (s *memoryOperationStore) ResetTargetForRetry(_ context.Context, owner Owner, lease Lease) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	actual, ok := s.leases[lease.Key]
	if !ok || actual.Owner != owner || actual.Generation != lease.Generation || actual.State != "active" {
		return ErrLeaseConflict
	}
	op := s.operations[owner]
	for index, plan := range op.Targets {
		if leaseKeyForPlan(plan) != lease.Key {
			continue
		}
		if plan.Status != StatusSending && plan.Status != StatusSubmitted && plan.Status != StatusRecovering && plan.Status != StatusFailed {
			return ErrTargetNotClaimable
		}
		plan.Status = StatusPlanned
		plan.AttemptID, plan.OrderID, plan.ExchangeOrderID = "", "", ""
		plan.LeaseGeneration = lease.Generation
		op.Targets[index] = plan
		s.operations[owner] = op
		return nil
	}
	return ErrOperationNotFound
}

func (s *memoryOperationStore) RecordSubmission(_ context.Context, owner Owner, key LeaseKey, submission Submission) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := s.operations[owner]
	for index, plan := range op.Targets {
		if leaseKeyForPlan(plan) == key {
			plan.Status = StatusSubmitted
			plan.AttemptID = submission.AttemptID
			plan.OrderID = submission.OrderID
			plan.ExchangeOrderID = submission.ExchangeOrderID
			op.Targets[index] = plan
			s.operations[owner] = op
			return nil
		}
	}
	return ErrOperationNotFound
}

func (s *memoryOperationStore) RecordTargetResult(_ context.Context, owner Owner, result TargetResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := s.operations[owner]
	for index, plan := range op.Targets {
		if plan.Target == result.Target && plan.BaseAsset == result.BaseAsset {
			plan.Status, plan.Code, plan.Message, plan.OrderID = result.Status, result.Code, result.Message, result.OrderID
			op.Targets[index] = plan
			s.operations[owner] = op
			return nil
		}
	}
	return ErrOperationNotFound
}

func (s *memoryOperationStore) CompleteOperation(_ context.Context, owner Owner, result Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := s.operations[owner]
	op.Status = result.Status
	op.FailureCode = result.Code
	op.ReconciliationRunID = result.ReconciliationRunID
	op.ReconciliationRequired = result.ReconciliationRequired
	copyResult := result
	op.FinalResult = &copyResult
	s.operations[owner] = op
	return nil
}

func (s *memoryOperationStore) ReleaseLeases(_ context.Context, owner Owner, leases []Lease) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.releaseErr != nil {
		return s.releaseErr
	}
	for _, expected := range leases {
		actual, ok := s.leases[expected.Key]
		if !ok || actual.Owner != owner || actual.Generation != expected.Generation {
			return errors.New("lease CAS mismatch")
		}
		delete(s.leases, expected.Key)
	}
	return nil
}

func (s *memoryOperationStore) BlockLeases(_ context.Context, owner Owner, leases []Lease, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocked = true
	for _, expected := range leases {
		lease := s.leases[expected.Key]
		if lease.Owner == owner {
			lease.State = "blocking"
			s.leases[expected.Key] = lease
		}
	}
	return nil
}

func leaseKeyForPlan(plan TargetPlan) LeaseKey {
	return LeaseKey{VenueID: plan.Target.VenueID, Exchange: plan.Target.Exchange, Market: plan.Target.Market, BaseAsset: plan.BaseAsset}
}

func cloneOperation(value Operation) Operation {
	value.Targets = append([]TargetPlan(nil), value.Targets...)
	if value.FinalResult != nil {
		copyResult := *value.FinalResult
		value.FinalResult = &copyResult
	}
	return value
}
