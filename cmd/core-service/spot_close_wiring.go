package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	ordersvc "github.com/hushine-tech/core-service/internal/order/service"
	"github.com/hushine-tech/core-service/internal/order/spotclose"
	"github.com/hushine-tech/core-service/internal/reconciliation"
)

type pendingSpotRepairStore interface {
	BeginSpotRepair(context.Context, reconciliation.SpotRepairRequest) error
	FindSpotRepair(context.Context, string) (reconciliation.SpotRepairResult, bool, error)
}

type spotCloseOrderRepository interface {
	spotclose.OperationStore
	spotclose.AdmissionGuard
	spotclose.DurableOrderStateReader
}

type spotClosePortfolioRepository interface {
	spotclose.DeclarationReader
	spotclose.BacktestWalletReader
}

func configureProductionSpotClose(
	orderService *ordersvc.OrderGRPCService,
	meta spotclose.RouteMetaGetter,
	declarations spotClosePortfolioRepository,
	policy *capability.Policy,
	registry *exchangeadapter.Registry,
	facts spotclose.FactsReader,
	store spotCloseOrderRepository,
	reconciler spotclose.Reconciler,
) error {
	missing := make([]string, 0)
	if orderService == nil {
		missing = append(missing, "order service")
	}
	if meta == nil {
		missing = append(missing, "Portfolio metadata/session resolver")
	}
	if declarations == nil {
		missing = append(missing, "Spot ORDER_TARGET declaration reader")
	}
	if policy == nil {
		missing = append(missing, "Spot capability policy")
	}
	if registry == nil {
		missing = append(missing, "exchange adapter registry")
	}
	if facts == nil {
		missing = append(missing, "Spot risk facts reader")
	}
	if store == nil {
		missing = append(missing, "Spot close durable order repository")
	}
	if reconciler == nil {
		missing = append(missing, "synchronous Spot close reconciler")
	}
	if len(missing) > 0 {
		return fmt.Errorf("Spot close production wiring unavailable: %s", strings.Join(missing, ", "))
	}
	planner := spotclose.NewPlanner(spotclose.Dependencies{
		Resolver: spotclose.NewProductionResolver(meta, declarations, policy),
		Metadata: spotclose.NewRegistryMetadataReader(registry),
		Account:  spotclose.NewRoutedAccountReader(registry, declarations),
		Facts:    facts, Store: store, Placer: orderService,
		Waiter:          spotclose.NewRepositoryTerminalWaiter(store, 250*time.Millisecond),
		AttemptResolver: orderService, Reconciler: reconciler,
		Now: time.Now, LeaseTTL: 5 * time.Minute,
	})
	orderService.SetSpotClosePlanner(planner, store)
	return nil
}

type spotCloseReconciler struct {
	store       pendingSpotRepairStore
	coordinator spotRepairCoordinator
	mu          sync.Mutex
	requests    map[string]reconciliation.SpotRepairRequest
}

func newSpotCloseReconciler(store pendingSpotRepairStore, coordinator spotRepairCoordinator) (*spotCloseReconciler, error) {
	if store == nil {
		return nil, errors.New("Spot close pending reconciliation store is unavailable")
	}
	if coordinator == nil {
		return nil, errors.New("Spot close reconciliation coordinator is unavailable")
	}
	return &spotCloseReconciler{store: store, coordinator: coordinator, requests: make(map[string]reconciliation.SpotRepairRequest)}, nil
}

func (r *spotCloseReconciler) BeginSpotCloseRun(ctx context.Context, input spotclose.SpotCloseReconciliationRequest) (string, error) {
	if r == nil || r.store == nil || r.coordinator == nil {
		return "", errors.New("Spot close reconciliation dependencies are unavailable")
	}
	target := input.Route.Target
	if input.Request.UserID <= 0 || input.Request.PortfolioID <= 0 || target.VenueID <= 0 ||
		strings.TrimSpace(input.Owner.SessionID) == "" || strings.TrimSpace(input.Owner.OperationID) == "" ||
		target.Exchange != domain.ExchangeBinance || target.Market != domain.MarketSpot ||
		(input.Route.Environment != domain.EnvironmentDemo && input.Route.Environment != domain.EnvironmentLive) {
		return "", errors.New("invalid Spot close reconciliation request")
	}
	runID := deterministicSpotCloseRepairRunID(input)
	request := reconciliation.SpotRepairRequest{
		RunID: runID, PortfolioID: input.Request.PortfolioID, VenueID: target.VenueID,
		UserID: input.Request.UserID, SessionID: strings.TrimSpace(input.Owner.SessionID),
		StrategyID: input.Request.StrategyID, Exchange: target.Exchange,
		Environment: input.Route.Environment, Market: target.Market,
		RepairSource: reconciliation.SpotRepairSourceStopClose, TriggeredAt: input.TriggeredAt.UTC(),
	}
	if err := r.store.BeginSpotRepair(ctx, request); err != nil {
		return "", fmt.Errorf("persist pending Spot close reconciliation: %w", err)
	}
	r.mu.Lock()
	r.requests[runID] = request
	r.mu.Unlock()
	return runID, nil
}

func (r *spotCloseReconciler) CompleteSpotCloseRun(ctx context.Context, runID string, _ spotclose.SpotCloseReconciliationResult) error {
	if r == nil || r.coordinator == nil {
		return errors.New("Spot close reconciliation coordinator is unavailable")
	}
	runID = strings.TrimSpace(runID)
	r.mu.Lock()
	request, ok := r.requests[runID]
	r.mu.Unlock()
	if !ok {
		return errors.New("pending Spot close reconciliation request is unavailable")
	}
	if _, err := r.coordinator.Reconcile(ctx, request); err != nil {
		terminal, found, findErr := r.store.FindSpotRepair(ctx, runID)
		if findErr != nil {
			return fmt.Errorf("verify failed Spot close reconciliation: %w", findErr)
		}
		if !found || terminal.RunID != runID || (terminal.RepairStatus != reconciliation.SpotRepairStatusFailed && terminal.RepairStatus != reconciliation.SpotRepairStatusSucceeded) {
			return fmt.Errorf("complete Spot close reconciliation: %w", err)
		}
	}
	r.mu.Lock()
	delete(r.requests, runID)
	r.mu.Unlock()
	return nil
}

func deterministicSpotCloseRepairRunID(input spotclose.SpotCloseReconciliationRequest) string {
	target := input.Route.Target
	raw := fmt.Sprintf(
		"spot-close-repair-v1|%s|%s|%d|%d|%d|%d|%d",
		strings.TrimSpace(input.Owner.SessionID), strings.TrimSpace(input.Owner.OperationID),
		input.Request.PortfolioID, target.VenueID, target.Exchange, input.Route.Environment, target.Market,
	)
	sum := sha256.Sum256([]byte(raw))
	return "spot-close-repair-" + hex.EncodeToString(sum[:16])
}
