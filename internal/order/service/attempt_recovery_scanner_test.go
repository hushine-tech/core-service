package service

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/order/executor"
	ordernotify "github.com/hushine-tech/core-service/internal/order/notification"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/order/repository"
)

type attemptRecoveryMetaCall struct {
	portfolioID, venueID          int64
	exchange, environment, market int32
}

type attemptRecoveryMetaGetter struct {
	stubMetaGetter
	scopedCalls []attemptRecoveryMetaCall
}

func (g *attemptRecoveryMetaGetter) GetForVenue(_ context.Context, portfolioID, venueID int64, exchange, environment, market int32) (portfoliometa.Meta, error) {
	g.scopedCalls = append(g.scopedCalls, attemptRecoveryMetaCall{portfolioID: portfolioID, venueID: venueID, exchange: exchange, environment: environment, market: market})
	return g.meta, g.err
}

func TestAttemptRecoveryScannerSettlesDuePendingAttemptOnlyFromCompleteFacts(t *testing.T) {
	now := time.Date(2026, 8, 24, 10, 0, 0, 0, time.UTC)
	attempt := dueRecoveringAttempt(now)
	repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}}
	router := &stubRouterExec{resolveResult: completeRecoveryResult()}
	metaGetter := &attemptRecoveryMetaGetter{stubMetaGetter: stubMetaGetter{meta: testOrderMeta(environmentDemo)}}
	svc := NewOrderGRPCService(metaGetter, router, repo)

	processed, err := NewAttemptRecoveryScanner(svc, repo, AttemptRecoveryScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if processed != 1 || len(repo.orders) != 1 || len(repo.fills) != 1 || len(repo.events) != 1 {
		t.Fatalf("durable recovery writes processed=%d orders=%d fills=%d events=%d", processed, len(repo.orders), len(repo.fills), len(repo.events))
	}
	if repo.attempts[0].Status != attemptStatusRecovered || repo.attempts[0].NextRecoveryAt != nil {
		t.Fatalf("recovered attempt = %+v", repo.attempts[0])
	}
	if repo.orders[0].CumulativeQuoteQtyDecimal != "1199.98" || repo.fills[0].QuoteQtyDecimal != "1199.98" || repo.fills[0].FeeAsset != "USDT" {
		t.Fatalf("raw recovery facts changed: order=%+v fill=%+v", repo.orders[0], repo.fills[0])
	}
	if len(metaGetter.scopedCalls) != 1 || metaGetter.scopedCalls[0] != (attemptRecoveryMetaCall{portfolioID: 1, venueID: 10, exchange: exchangeBinance, environment: environmentDemo, market: marketPerpetualFutures}) {
		t.Fatalf("scoped recovery meta calls = %+v", metaGetter.scopedCalls)
	}
}

func TestAttemptRecoveryScannerKeepsPendingAndKnownIdentityNotFoundRetryable(t *testing.T) {
	now := time.Date(2026, 8, 24, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		result executor.OrderResult
		err    error
	}{
		{name: "still pending", result: executor.OrderResult{
			ExchangeOrderID: "91", ClientOrderID: "coid-91", Symbol: "ETHUSDT", Status: "FILLED",
			OrigQtyDecimal: "0.5", ExecutedQtyDecimal: "0.5", RemainingQtyDecimal: "0",
			AvgPriceDecimal: "2399.96", FillPending: true,
		}},
		{name: "transient not found with exchange identity", err: executor.ErrOrderNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			attempt := dueRecoveringAttempt(now)
			repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}}
			router := &stubRouterExec{resolveResult: tt.result, resolveErr: tt.err}
			svc := NewOrderGRPCService(&stubMetaGetter{meta: testOrderMeta(environmentDemo)}, router, repo)
			processed, err := NewAttemptRecoveryScanner(svc, repo, AttemptRecoveryScannerConfig{}).ScanOnce(context.Background(), now)
			if err != nil {
				t.Fatalf("ScanOnce: %v", err)
			}
			if processed != 0 || len(repo.orders) != 0 || len(repo.fills) != 0 || len(repo.events) != 0 {
				t.Fatalf("pending retry wrote authority: processed=%d orders=%+v fills=%+v events=%+v", processed, repo.orders, repo.fills, repo.events)
			}
			got := repo.attempts[0]
			if got.Status != attemptStatusRecovering || got.ExchangeOrderID != "91" || got.RecoveryAttempts != 2 ||
				got.NextRecoveryAt == nil || !got.NextRecoveryAt.Equal(now.Add(10*time.Second)) {
				t.Fatalf("attempt is not durably retryable: %+v", got)
			}
		})
	}
}

func TestAttemptRecoveryScannerDeadlineIsTerminalAndNotified(t *testing.T) {
	now := time.Date(2026, 8, 24, 10, 0, 0, 0, time.UTC)
	attempt := dueRecoveringAttempt(now)
	attempt.RecoveryDeadlineAt = timePtr(now)
	repo := &stubRepo{attempts: []repository.OrderAttempt{attempt}}
	pub := &recordingNotificationPublisher{}
	svc := NewOrderGRPCService(&stubMetaGetter{meta: testOrderMeta(environmentDemo)}, &stubRouterExec{}, repo, pub)

	processed, err := NewAttemptRecoveryScanner(svc, repo, AttemptRecoveryScannerConfig{}).ScanOnce(context.Background(), now)
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if processed != 1 || len(repo.orders) != 0 || len(repo.fills) != 0 || len(repo.events) != 0 {
		t.Fatalf("deadline result processed=%d orders=%+v fills=%+v events=%+v", processed, repo.orders, repo.fills, repo.events)
	}
	got := repo.attempts[0]
	if got.Status != attemptStatusRecoveryFailed || got.NextRecoveryAt != nil || !strings.Contains(got.RecoveryError, "deadline") {
		t.Fatalf("deadline attempt = %+v", got)
	}
	if len(pub.events) != 1 || pub.events[0].EventType != ordernotify.EventOrderRecoveryFailed {
		t.Fatalf("deadline notifications = %+v", pub.events)
	}
	detail := structuredAttemptError(got)
	if detail.GetCode() != "ORDER_RECOVERY_DEADLINE_EXCEEDED" || detail.GetRetryable() {
		t.Fatalf("deadline error detail = %+v, want explicit terminal non-retryable error", detail)
	}
}

func dueRecoveringAttempt(now time.Time) repository.OrderAttempt {
	started := now.Add(-time.Minute)
	next := now.Add(-time.Second)
	deadline := now.Add(time.Hour)
	return repository.OrderAttempt{
		AttemptID: "attempt-91", IntentID: "intent-91", Time: started,
		PortfolioID: 1, VenueID: 10, UserID: 77, StrategyID: 9, SessionID: "sess-91",
		Environment: environmentDemo, Exchange: exchangeBinance, Market: marketPerpetualFutures,
		OrderType: orderTypeMarket, Symbol: "ETHUSDT", Side: "BUY", RequestedQtyDecimal: "0.5",
		MarkPriceDecimal: "2400", Status: attemptStatusRecovering, ClientOrderID: "coid-91", ExchangeOrderID: "91",
		RecoveryError: "raw facts pending", RecoveryStartedAt: &started, NextRecoveryAt: &next,
		RecoveryDeadlineAt: &deadline, RecoveryAttempts: 1,
	}
}

func completeRecoveryResult() executor.OrderResult {
	return executor.OrderResult{
		ExchangeOrderID: "91", ClientOrderID: "coid-91", Symbol: "ETHUSDT", Side: "BUY", Status: "FILLED",
		OrigQtyDecimal: "0.5", ExecutedQtyDecimal: "0.5", RemainingQtyDecimal: "0",
		AvgPriceDecimal: "2399.96", CumulativeQuoteQtyDecimal: "1199.98",
		Fills: []executor.FillResult{{
			ExchangeTradeID: "9101", ExchangeOrderID: "91", Symbol: "ETHUSDT", QtyDecimal: "0.5", FillPriceDecimal: "2400",
			QuoteQtyDecimal: "1199.98", FeeDecimal: "0.08", FeeAsset: "USDT",
			TradeTime: time.UnixMilli(1700000009101).UTC(),
		}},
	}
}

func timePtr(value time.Time) *time.Time { return &value }
