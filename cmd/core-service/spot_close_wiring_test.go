package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/order/spotclose"
	"github.com/hushine-tech/core-service/internal/reconciliation"
)

type pendingSpotRepairStoreStub struct {
	requests []reconciliation.SpotRepairRequest
	err      error
	events   *[]string
	terminal *reconciliation.SpotRepairResult
}

func (s *pendingSpotRepairStoreStub) BeginSpotRepair(_ context.Context, req reconciliation.SpotRepairRequest) error {
	if s.events != nil {
		*s.events = append(*s.events, "pending")
	}
	if s.err != nil {
		return s.err
	}
	s.requests = append(s.requests, req)
	return nil
}

func (s *pendingSpotRepairStoreStub) FindSpotRepair(_ context.Context, runID string) (reconciliation.SpotRepairResult, bool, error) {
	if s.terminal == nil || s.terminal.RunID != runID {
		return reconciliation.SpotRepairResult{}, false, nil
	}
	return *s.terminal, true, nil
}

type spotCloseCoordinatorStub struct {
	requests []reconciliation.SpotRepairRequest
	err      error
	events   *[]string
}

func (s *spotCloseCoordinatorStub) Reconcile(_ context.Context, req reconciliation.SpotRepairRequest) (reconciliation.SpotRepairResult, error) {
	if s.events != nil {
		*s.events = append(*s.events, "reconcile")
	}
	s.requests = append(s.requests, req)
	return reconciliation.SpotRepairResult{RunID: req.RunID}, s.err
}

func TestSpotCloseReconcilerPersistsPendingBeforeSynchronousRepair(t *testing.T) {
	events := []string{}
	store := &pendingSpotRepairStoreStub{events: &events}
	coordinator := &spotCloseCoordinatorStub{events: &events}
	adapter, err := newSpotCloseReconciler(store, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	request := spotclose.SpotCloseReconciliationRequest{
		Owner:   spotclose.Owner{SessionID: "session-1", OperationID: "stop-1"},
		Request: spotclose.Request{UserID: 7, PortfolioID: 8, StrategyID: 9, SessionID: "session-1", OperationID: "stop-1"},
		Route: spotclose.ResolvedTarget{
			Target:      spotclose.Target{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Symbol: "BTCUSDT"},
			Environment: domain.EnvironmentDemo,
		},
		FailureCode: spotclose.CodeResidualBalance,
		TriggeredAt: time.Unix(1_700_000_000, 0).UTC(),
	}
	runID, err := adapter.BeginSpotCloseRun(context.Background(), request)
	if err != nil || runID == "" || len(store.requests) != 1 {
		t.Fatalf("runID=%q pending=%#v err=%v", runID, store.requests, err)
	}
	if err := adapter.CompleteSpotCloseRun(context.Background(), runID, spotclose.SpotCloseReconciliationResult{Status: spotclose.ResultStopFailed}); err != nil {
		t.Fatal(err)
	}
	if len(coordinator.requests) != 1 || coordinator.requests[0].RunID != runID {
		t.Fatalf("coordinator requests=%#v", coordinator.requests)
	}
	if len(events) != 2 || events[0] != "pending" || events[1] != "reconcile" {
		t.Fatalf("durability order=%v", events)
	}

	secondID, err := adapter.BeginSpotCloseRun(context.Background(), request)
	if err != nil || secondID != runID {
		t.Fatalf("deterministic retry runID=%q err=%v", secondID, err)
	}
}

func TestSpotCloseReconcilerNeverReturnsIDWhenPendingInsertFails(t *testing.T) {
	adapter, err := newSpotCloseReconciler(
		&pendingSpotRepairStoreStub{err: errors.New("database unavailable")},
		&spotCloseCoordinatorStub{},
	)
	if err != nil {
		t.Fatal(err)
	}
	runID, beginErr := adapter.BeginSpotCloseRun(context.Background(), spotclose.SpotCloseReconciliationRequest{
		Owner:   spotclose.Owner{SessionID: "session-1", OperationID: "stop-1"},
		Request: spotclose.Request{UserID: 7, PortfolioID: 8, StrategyID: 9, SessionID: "session-1", OperationID: "stop-1"},
		Route: spotclose.ResolvedTarget{
			Target:      spotclose.Target{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Symbol: "BTCUSDT"},
			Environment: domain.EnvironmentDemo,
		},
	})
	if beginErr == nil || runID != "" {
		t.Fatalf("runID=%q err=%v", runID, beginErr)
	}
}

func TestSpotCloseReconcilerAcceptsDurableFailedRepairAsCompleted(t *testing.T) {
	terminal := reconciliation.SpotRepairResult{RunID: "placeholder", RepairStatus: reconciliation.SpotRepairStatusFailed}
	store := &pendingSpotRepairStoreStub{terminal: &terminal}
	coordinator := &spotCloseCoordinatorStub{err: errors.New("authoritative account unavailable")}
	adapter, err := newSpotCloseReconciler(store, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	request := spotclose.SpotCloseReconciliationRequest{
		Owner:   spotclose.Owner{SessionID: "session-1", OperationID: "stop-1"},
		Request: spotclose.Request{UserID: 7, PortfolioID: 8, StrategyID: 9, SessionID: "session-1", OperationID: "stop-1"},
		Route: spotclose.ResolvedTarget{
			Target:      spotclose.Target{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Symbol: "BTCUSDT"},
			Environment: domain.EnvironmentDemo,
		},
	}
	runID, err := adapter.BeginSpotCloseRun(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	terminal.RunID = runID
	if err := adapter.CompleteSpotCloseRun(context.Background(), runID, spotclose.SpotCloseReconciliationResult{}); err != nil {
		t.Fatalf("durable failed repair was treated as missing persistence: %v", err)
	}
}

func TestSpotCloseProductionWiringNamesEveryMissingDependency(t *testing.T) {
	err := configureProductionSpotClose(nil, nil, nil, nil, nil, nil, nil, nil)
	if err == nil {
		t.Fatal("missing production dependencies were accepted")
	}
	for _, name := range []string{
		"order service", "Portfolio metadata/session resolver", "Spot ORDER_TARGET declaration reader",
		"Spot capability policy", "exchange adapter registry", "Spot risk facts reader",
		"Spot close durable order repository", "synchronous Spot close reconciler",
	} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("error %q does not name %q", err, name)
		}
	}
}
