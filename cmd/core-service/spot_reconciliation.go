package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	orderlifecycle "github.com/hushine-tech/core-service/internal/order/lifecycle"
	orderportfoliometa "github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/reconciliation"
)

type spotRouteRecoveryManager interface {
	RecoverSpotRoute(ctx context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) ([]domain.SpotRepairIdentity, error)
}

type spotSnapshotRecoveryClient interface {
	ReadPortfolioSnapshot(ctx context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) (exchangeadapter.PortfolioSnapshot, error)
}

type spotRepairCoordinator interface {
	Reconcile(ctx context.Context, req reconciliation.SpotRepairRequest) (reconciliation.SpotRepairResult, error)
}

type spotVenueMetaGetter interface {
	GetForVenue(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) (orderportfoliometa.Meta, error)
}

type spotLifecycleRepairAdapter struct {
	manager spotRouteRecoveryManager
}

func (a spotLifecycleRepairAdapter) RecoverSpotRoute(ctx context.Context, req reconciliation.SpotRepairRequest) ([]domain.SpotRepairIdentity, error) {
	return a.manager.RecoverSpotRoute(ctx, req.PortfolioID, req.VenueID, req.Exchange, req.Environment, req.Market)
}

type spotAuthoritativeAccountAdapter struct {
	client spotSnapshotRecoveryClient
}

func (a spotAuthoritativeAccountAdapter) ReadSpotAccount(ctx context.Context, req reconciliation.SpotRepairRequest) (domain.OnlinePortfolioInfo, error) {
	snapshot, err := a.client.ReadPortfolioSnapshot(ctx, req.PortfolioID, req.VenueID, req.Exchange, req.Environment, req.Market)
	if err != nil {
		return domain.OnlinePortfolioInfo{}, err
	}
	if snapshot.OnlineInfo == nil {
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("authoritative Spot account reader returned no canonical wallet")
	}
	return *snapshot.OnlineInfo, nil
}

type spotReconnectCoordinatorAdapter struct {
	coordinator spotRepairCoordinator
}

func (a spotReconnectCoordinatorAdapter) ReconcileSpotReconnect(ctx context.Context, req orderexecutor.SpotReconnectRepairRequest) error {
	if a.coordinator == nil {
		return fmt.Errorf("Spot reconnect repair coordinator is unavailable")
	}
	_, err := a.coordinator.Reconcile(ctx, reconciliation.SpotRepairRequest{
		RunID: req.RunID, PortfolioID: req.PortfolioID, VenueID: req.VenueID, UserID: req.UserID,
		SessionID: req.SessionID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
		RepairSource: reconciliation.SpotRepairSourceUserStreamReconnect, TriggeredAt: req.TriggeredAt,
	})
	return err
}

func (a spotReconnectCoordinatorAdapter) ReconcileSpotOrderEvent(ctx context.Context, req orderexecutor.SpotOrderEventRepairRequest) error {
	if a.coordinator == nil {
		return fmt.Errorf("Spot order-event repair coordinator is unavailable")
	}
	_, err := a.coordinator.Reconcile(ctx, reconciliation.SpotRepairRequest{
		RunID: req.RunID, PortfolioID: req.PortfolioID, VenueID: req.VenueID, UserID: req.UserID,
		SessionID: req.SessionID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
		RepairSource: reconciliation.SpotRepairSourceOrderEvent, TriggeredAt: req.TriggeredAt,
	})
	return err
}

func newSpotAcceptedTimeoutObserver(metaGetter spotVenueMetaGetter, coordinator spotRepairCoordinator) func(context.Context, orderlifecycle.OpenOrder, orderlifecycle.OrderState) error {
	return func(ctx context.Context, order orderlifecycle.OpenOrder, state orderlifecycle.OrderState) error {
		if domain.Market(order.Market) != domain.MarketSpot {
			return nil
		}
		if metaGetter == nil || coordinator == nil {
			return fmt.Errorf("Spot accepted-timeout repair dependencies are unavailable")
		}
		meta, err := metaGetter.GetForVenue(ctx, order.PortfolioID, order.VenueID, order.Exchange, order.Environment, order.Market)
		if err != nil {
			return fmt.Errorf("resolve accepted-timeout Spot Venue: %w", err)
		}
		if meta.PortfolioID != order.PortfolioID || meta.VenueID != order.VenueID || meta.UserID <= 0 {
			return fmt.Errorf("accepted-timeout Spot Venue metadata does not match persisted order")
		}
		triggeredAt := state.UpdatedAt
		if triggeredAt.IsZero() {
			triggeredAt = time.Now().UTC()
		}
		_, err = coordinator.Reconcile(ctx, reconciliation.SpotRepairRequest{
			RunID: uuid.NewString(), PortfolioID: order.PortfolioID, VenueID: order.VenueID, UserID: meta.UserID,
			SessionID: order.SessionID, Exchange: domain.Exchange(order.Exchange), Environment: domain.Environment(order.Environment),
			Market: domain.Market(order.Market), RepairSource: reconciliation.SpotRepairSourceAcceptedTimeout, TriggeredAt: triggeredAt,
		})
		return err
	}
}
