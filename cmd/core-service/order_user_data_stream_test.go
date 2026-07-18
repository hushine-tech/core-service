package main

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	orderlifecycle "github.com/hushine-tech/core-service/internal/order/lifecycle"
	orderportfoliometa "github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/reconciliation"
)

type orderUserDataStreamManagerStub struct {
	calls  int
	cancel context.CancelFunc
}

func (s *orderUserDataStreamManagerStub) SyncOnce(context.Context) (int, error) {
	s.calls++
	if s.cancel != nil {
		s.cancel()
	}
	return 0, nil
}

func TestRunOrderUserDataStreamManagerRunsInitialSync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stub := &orderUserDataStreamManagerStub{cancel: cancel}

	done := make(chan struct{})
	go func() {
		runOrderUserDataStreamManager(ctx, stub, time.Hour)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for runner")
	}
	if stub.calls != 1 {
		t.Fatalf("SyncOnce calls = %d, want 1", stub.calls)
	}
}

type spotRouteRecoveryStub struct {
	portfolioID int64
	venueID     int64
	exchange    domain.Exchange
	environment domain.Environment
	market      domain.Market
}

func (s *spotRouteRecoveryStub) RecoverSpotRoute(_ context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) ([]domain.SpotRepairIdentity, error) {
	s.portfolioID, s.venueID, s.exchange, s.environment, s.market = portfolioID, venueID, exchange, environment, market
	return []domain.SpotRepairIdentity{{VenueID: venueID, Symbol: "BTCUSDT", ExchangeTradeID: "9001"}}, nil
}

type spotSnapshotRecoveryStub struct {
	portfolioID int64
	venueID     int64
	exchange    domain.Exchange
	environment domain.Environment
	market      domain.Market
}

func (s *spotSnapshotRecoveryStub) ReadPortfolioSnapshot(_ context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) (exchangeadapter.PortfolioSnapshot, error) {
	s.portfolioID, s.venueID, s.exchange, s.environment, s.market = portfolioID, venueID, exchange, environment, market
	return exchangeadapter.PortfolioSnapshot{OnlineInfo: &domain.OnlinePortfolioInfo{
		PortfolioID: portfolioID,
		Spot:        domain.SpotWallet{Assets: []domain.SpotAsset{{Asset: "USDT", FreeDecimal: "10", LockedDecimal: "0"}}},
	}}, nil
}

type spotCoordinatorStub struct {
	req reconciliation.SpotRepairRequest
}

func (s *spotCoordinatorStub) Reconcile(_ context.Context, req reconciliation.SpotRepairRequest) (reconciliation.SpotRepairResult, error) {
	s.req = req
	return reconciliation.SpotRepairResult{RunID: req.RunID}, nil
}

type spotAcceptedTimeoutMetaStub struct {
	portfolioID int64
	venueID     int64
}

func (s *spotAcceptedTimeoutMetaStub) GetForVenue(_ context.Context, portfolioID, venueID int64, _, _, _ int32) (orderportfoliometa.Meta, error) {
	s.portfolioID, s.venueID = portfolioID, venueID
	return orderportfoliometa.Meta{PortfolioID: portfolioID, VenueID: venueID, UserID: 30}, nil
}

func TestSpotAcceptedTimeoutObserverRoutesThroughCoordinator(t *testing.T) {
	meta := &spotAcceptedTimeoutMetaStub{}
	coordinator := &spotCoordinatorStub{}
	observe := newSpotAcceptedTimeoutObserver(meta, coordinator)
	now := time.Unix(123, 0).UTC()
	err := observe(context.Background(), orderlifecycle.OpenOrder{
		SessionID: "session-1", PortfolioID: 10, VenueID: 20,
		Exchange: int32(domain.ExchangeBinance), Environment: int32(domain.EnvironmentDemo), Market: int32(domain.MarketSpot),
	}, orderlifecycle.OrderState{Status: "NEW", UpdatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	if meta.portfolioID != 10 || meta.venueID != 20 || coordinator.req.RunID == "" || coordinator.req.UserID != 30 ||
		coordinator.req.SessionID != "session-1" || coordinator.req.RepairSource != reconciliation.SpotRepairSourceAcceptedTimeout ||
		!coordinator.req.TriggeredAt.Equal(now) {
		t.Fatalf("accepted-timeout repair meta=%+v request=%+v", meta, coordinator.req)
	}
}

func TestSpotReconnectAdaptersPreserveRouteAndSource(t *testing.T) {
	manager := &spotRouteRecoveryStub{}
	lifecycleAdapter := spotLifecycleRepairAdapter{manager: manager}
	req := reconciliation.SpotRepairRequest{
		RunID: "run-1", PortfolioID: 10, VenueID: 20, UserID: 30, SessionID: "session-1",
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		RepairSource: reconciliation.SpotRepairSourceUserStreamReconnect,
	}
	identities, err := lifecycleAdapter.RecoverSpotRoute(context.Background(), req)
	if err != nil || len(identities) != 1 || manager.portfolioID != 10 || manager.venueID != 20 ||
		manager.exchange != domain.ExchangeBinance || manager.environment != domain.EnvironmentDemo || manager.market != domain.MarketSpot {
		t.Fatalf("lifecycle adapter identities=%+v manager=%+v err=%v", identities, manager, err)
	}

	snapshotClient := &spotSnapshotRecoveryStub{}
	accountAdapter := spotAuthoritativeAccountAdapter{client: snapshotClient}
	account, err := accountAdapter.ReadSpotAccount(context.Background(), req)
	if err != nil || account.PortfolioID != 10 || snapshotClient.portfolioID != 10 || snapshotClient.venueID != 20 ||
		snapshotClient.exchange != domain.ExchangeBinance || snapshotClient.environment != domain.EnvironmentDemo || snapshotClient.market != domain.MarketSpot {
		t.Fatalf("account adapter account=%+v client=%+v err=%v", account, snapshotClient, err)
	}

	coordinator := &spotCoordinatorStub{}
	reconnectAdapter := spotReconnectCoordinatorAdapter{coordinator: coordinator}
	triggeredAt := time.Unix(123, 0).UTC()
	err = reconnectAdapter.ReconcileSpotReconnect(context.Background(), orderexecutor.SpotReconnectRepairRequest{
		RunID: "run-2", PortfolioID: 10, VenueID: 20, UserID: 30, SessionID: "session-1",
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot, TriggeredAt: triggeredAt,
	})
	if err != nil || coordinator.req.RunID != "run-2" || coordinator.req.RepairSource != reconciliation.SpotRepairSourceUserStreamReconnect ||
		!coordinator.req.TriggeredAt.Equal(triggeredAt) {
		t.Fatalf("reconnect coordinator request=%+v err=%v", coordinator.req, err)
	}
}
