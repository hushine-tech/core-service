package service

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/orderv1"
	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/capability"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/order/spotclose"
)

type stubSpotClosePlanner struct {
	result  spotclose.Result
	err     error
	calls   int
	request spotclose.Request
}

func (p *stubSpotClosePlanner) Close(_ context.Context, req spotclose.Request) (spotclose.Result, error) {
	p.calls++
	p.request = req
	return p.result, p.err
}

type stubAdmissionGuard struct {
	err     error
	calls   int
	request spotclose.AdmissionRequest
}

func (g *stubAdmissionGuard) ReviewSpotOrderAdmission(_ context.Context, req spotclose.AdmissionRequest) error {
	g.calls++
	g.request = req
	return g.err
}

func TestCloseSpotTargetsDelegatesCanonicalIdentityAndMapsResponse(t *testing.T) {
	planner := &stubSpotClosePlanner{result: spotclose.Result{
		Status:      spotclose.ResultStopped,
		OperationID: "stop-1",
		Results: []spotclose.TargetResult{{
			Target:    spotclose.Target{VenueID: 10, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Symbol: "BTCUSDT"},
			BaseAsset: "BTC", PlannedQtyDecimal: "0.01000000", OrderID: "order-1", Status: "FILLED",
		}},
		FinalSnapshots: []*portfoliov1.VenueSnapshot{{VenueId: 10, Exchange: 1, Market: 1}},
	}}
	svc, _ := newTestSvc(testOrderMeta(environmentBacktest), nil, executor.OrderResult{}, nil)
	svc.SetSpotClosePlanner(planner, &stubAdmissionGuard{})

	response, err := svc.CloseSpotTargets(context.Background(), &orderv1.CloseSpotTargetsRequest{
		UserId: 7, PortfolioId: 8, StrategyId: 9, SessionId: "session-1", OperationId: "stop-1",
		Targets: []*orderv1.SpotCloseTarget{{VenueId: 10, Exchange: 1, Market: 1, Symbol: "btcusdt"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if planner.calls != 1 || planner.request.Targets[0].Symbol != "BTCUSDT" {
		t.Fatalf("planner=%+v", planner)
	}
	if response.GetStatus() != spotclose.ResultStopped || response.GetOperationId() != "stop-1" || len(response.GetResults()) != 1 || len(response.GetFinalSnapshots()) != 1 {
		t.Fatalf("response=%#v", response)
	}
	if response.GetResults()[0].GetBaseAsset() != "BTC" || response.GetResults()[0].GetPlannedQtyDecimal() != "0.01000000" {
		t.Fatalf("target result=%#v", response.GetResults()[0])
	}
}

func TestPlaceOrderCloseLeaseRejectsOrdinaryOrderBeforeRiskAuditAndExchange(t *testing.T) {
	meta := portfoliometa.Meta{
		PortfolioID: 8, VenueID: 10, UserID: 7, Environment: environmentDemo,
		Exchange: exchangeBinance, Market: marketSpot,
	}
	repo := &stubRepo{}
	router := &stubRouterExec{}
	risk := &stubRiskGate{}
	guard := &stubAdmissionGuard{err: spotclose.ErrLeaseConflict}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: meta}, router, repo)
	svc.SetProductCapabilityPolicy(capability.NewPolicy(config.SpotUSDTFlags{Demo: true}))
	svc.SetRiskGate(risk)
	svc.SetSpotClosePlanner(&stubSpotClosePlanner{}, guard)

	response, err := svc.PlaceOrder(context.Background(), spotPlaceRequest("session-1"))
	if err != nil {
		t.Fatal(err)
	}
	if response.GetError().GetCode() != spotclose.CodeLeaseConflict {
		t.Fatalf("response=%#v", response)
	}
	if guard.calls != 1 || risk.calls != 0 || router.executeCalls != 0 || len(repo.intents) != 0 || len(repo.attempts) != 0 {
		t.Fatalf("guard=%d risk=%d router=%d intents=%d attempts=%d", guard.calls, risk.calls, router.executeCalls, len(repo.intents), len(repo.attempts))
	}
}

func TestInternalCloseAdmissionUsesDrainPolicyAndPersistedClientIdentity(t *testing.T) {
	meta := portfoliometa.Meta{
		PortfolioID: 8, VenueID: 10, UserID: 7, Environment: environmentDemo,
		Exchange: exchangeBinance, Market: marketSpot,
	}
	repo := &stubRepo{}
	router := &stubRouterExec{result: executor.OrderResult{
		ExchangeOrderID: "exchange-1", ClientOrderID: "close-client-1", Symbol: "BTCUSDT", Side: "SELL",
		Status: "FILLED", OrigQtyDecimal: "0.01000000",
		ExecutedQtyDecimal: "0.01000000", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "50000", CumulativeQuoteQtyDecimal: "500",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "trade-close-1", ExchangeOrderID: "exchange-1", Symbol: "BTCUSDT", QtyDecimal: "0.01000000", FillPriceDecimal: "50000",
			QuoteQtyDecimal: "500", FeeDecimal: "0",
			TradeTime: time.UnixMilli(1700000000011).UTC(),
		}},
	}}
	guard := &stubAdmissionGuard{}
	metaGetter := &stubMetaGetter{meta: meta}
	svc := NewOrderGRPCService(metaGetter, router, repo)
	// Default policy is disabled. A validated active Session may still drain.
	svc.SetSpotClosePlanner(&stubSpotClosePlanner{}, guard)
	setTrustedUSDTSpotFacts(svc, "BTCUSDT")
	request := spotPlaceRequest("session-1")
	request.IntentId = "close-intent-1"
	request.ReduceOnly = true
	owner := spotclose.AdmissionOwner{
		Owner:     spotclose.Owner{SessionID: "session-1", OperationID: "stop-1"},
		BaseAsset: "BTC", Generation: 3,
		IntentID: "close-intent-1", ClientOrderID: "close-client-1",
	}

	response, err := svc.PlaceOrder(spotclose.WithAdmissionOwner(context.Background(), owner), request)
	if err != nil {
		t.Fatal(err)
	}
	if response.GetAttemptStatus() != attemptStatusAccepted || response.GetClientOrderId() != "close-client-1" {
		t.Fatalf("response=%#v", response)
	}
	if len(metaGetter.validatedSessions) != 1 || metaGetter.validatedSessions[0] != "session-1" {
		t.Fatalf("validated=%v", metaGetter.validatedSessions)
	}
	if guard.calls != 1 || guard.request.Owner == nil || guard.request.Owner.Owner != owner.Owner || router.lastReq.ClientOrderID != "close-client-1" {
		t.Fatalf("guard=%+v router=%+v", guard, router.lastReq)
	}
}

func spotPlaceRequest(sessionID string) *orderv1.PlaceOrderRequest {
	return &orderv1.PlaceOrderRequest{
		PortfolioId: 8, StrategyId: 9, SessionId: sessionID,
		Exchange: exchangeBinance, Market: marketSpot, Symbol: "BTCUSDT",
		Side: "SELL", QtyDecimal: "0.01000000",
		MarkPriceDecimal: "50000", OrderType: "MARKET",
	}
}
