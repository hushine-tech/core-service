package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/order/lifecycle"
)

func TestCanonicalExecutionMarkLifecycleFirstThenFinalize(t *testing.T) {
	for _, tc := range []struct {
		name     string
		incoming *lifecycle.ExecutionMark
	}{
		{name: "distinct valid", incoming: repositoryExecutionMark("3001", 2)},
		{name: "missing", incoming: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, ctx, event, attempt, fill := canonicalExecutionMarkFixture(t, "lifecycle-first")
			first := repositoryExecutionMark("2999", 1)
			event.FillDelta.ExecutionMark = first
			if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
				t.Fatalf("save lifecycle-first fill: %v", err)
			}

			fill.ExecutionMark = tc.incoming
			fills := []OrderFill{fill}
			if err := repo.FinalizeOrderAttempt(ctx, attempt, nil, fills); err != nil {
				t.Fatalf("finalize duplicate fill: %v", err)
			}
			assertExecutionMarkPrice(t, "finalize caller fill", fills[0].ExecutionMark, first.PriceDecimal)

			event.FillDelta.ExecutionMark = tc.incoming
			returned, err := repo.SaveLifecycleEvent(ctx, event)
			if err != nil {
				t.Fatalf("replay lifecycle fill: %v", err)
			}
			assertCanonicalExecutionMarkPersistence(t, repo, ctx, event, returned, first.PriceDecimal)
		})
	}
}

func TestCanonicalExecutionMarkFinalizeFirstThenLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name     string
		incoming *lifecycle.ExecutionMark
	}{
		{name: "distinct valid", incoming: repositoryExecutionMark("3001", 2)},
		{name: "missing", incoming: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, ctx, event, attempt, fill := canonicalExecutionMarkFixture(t, "finalize-first")
			first := repositoryExecutionMark("2999", 1)
			fill.ExecutionMark = first
			fills := []OrderFill{fill}
			if err := repo.FinalizeOrderAttempt(ctx, attempt, nil, fills); err != nil {
				t.Fatalf("finalize first fill: %v", err)
			}
			assertExecutionMarkPrice(t, "finalize caller fill", fills[0].ExecutionMark, first.PriceDecimal)

			event.FillDelta.ExecutionMark = tc.incoming
			returned, err := repo.SaveLifecycleEvent(ctx, event)
			if err != nil {
				t.Fatalf("save lifecycle duplicate: %v", err)
			}
			assertCanonicalExecutionMarkPersistence(t, repo, ctx, event, returned, first.PriceDecimal)
		})
	}
}

func TestLifecycleExecutionMarkInvalidFirstValidSecondRepairsReplay(t *testing.T) {
	repo, ctx, event, _, _ := canonicalExecutionMarkFixture(t, "invalid-first")
	event.FillDelta.ExecutionMark = repositoryExecutionMark("0", 1)
	first, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("save invalid-first lifecycle fill: %v", err)
	}
	if first.FillDelta.ExecutionMark != nil {
		t.Fatalf("invalid initial execution mark returned as durable fact: %+v", first.FillDelta.ExecutionMark)
	}

	valid := repositoryExecutionMark("2999", 2)
	event.FillDelta.ExecutionMark = valid
	second, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("save valid duplicate lifecycle fill: %v", err)
	}
	assertCanonicalExecutionMarkPersistence(t, repo, ctx, event, second, valid.PriceDecimal)
}

func canonicalExecutionMarkFixture(t *testing.T, label string) (*TimescaleRepository, context.Context, lifecycle.Event, OrderAttempt, OrderFill) {
	t.Helper()
	repo, ctx := lifecycleTestRepo(t)
	seed := time.Now().UnixNano()
	event := lifecycleTestEvent(fmt.Sprintf("canonical-mark-%s-%d", label, seed), 1)
	seedLifecycleLinkedOrder(t, repo, ctx, event)
	price := "3000"
	attempt := OrderAttempt{
		AttemptID: event.AttemptID, IntentID: event.IntentID, Time: event.OccurredAt,
		PortfolioID: event.PortfolioID, VenueID: event.VenueID, UserID: event.PortfolioID + 1000,
		SessionID: event.SessionID, Environment: event.Environment, Exchange: event.Exchange, Market: event.Market,
		PositionSide: event.PositionSide, OrderType: 2, Symbol: event.FillDelta.Symbol, Side: event.Side,
		RequestedQtyDecimal: "0.3", RequestedPriceDecimal: &price, MarkPriceDecimal: "3000",
		Status: "ACCEPTED", ClientOrderID: "client-" + event.AttemptID,
		OrderID: event.OrderID, ExchangeOrderID: event.ExchangeOrderID,
	}
	fill := OrderFill{
		FillID:          "sync-" + event.OrderID + "-" + event.ExchangeTradeID,
		ExchangeTradeID: event.ExchangeTradeID, OrderID: event.OrderID, ExchangeOrderID: event.ExchangeOrderID,
		AttemptID: event.AttemptID, IntentID: event.IntentID, Time: event.FillDelta.TradeTime,
		PortfolioID: event.PortfolioID, VenueID: event.VenueID, UserID: event.PortfolioID + 1000,
		Symbol: event.FillDelta.Symbol, Side: event.Side, QtyDecimal: event.FillDelta.QtyDecimal,
		FillPriceDecimal: event.FillDelta.FillPriceDecimal, FeeDecimal: event.FillDelta.FeeDecimal,
		QuoteQtyDecimal: event.FillDelta.QuoteQtyDecimal, FeeAsset: event.FillDelta.FeeAsset, Status: "FILLED",
		Environment: event.Environment, Exchange: event.Exchange, Market: event.Market,
		PositionSide: event.PositionSide, SessionID: event.SessionID,
	}
	return repo, ctx, event, attempt, fill
}

func repositoryExecutionMark(price string, offset int) *lifecycle.ExecutionMark {
	observed := time.Date(2026, 9, 5, 12, 0, offset, 0, time.UTC)
	return &lifecycle.ExecutionMark{
		PriceDecimal: price,
		ObservedAt:   observed,
		ReceivedAt:   observed.Add(time.Millisecond),
		Source:       "binance_mark_price_stream_1s",
	}
}

func assertCanonicalExecutionMarkPersistence(t *testing.T, repo *TimescaleRepository, ctx context.Context, event, returned lifecycle.Event, wantPrice string) {
	t.Helper()
	assertExecutionMarkPrice(t, "returned lifecycle event", returned.FillDelta.ExecutionMark, wantPrice)
	fills, err := repo.ListOrderFillsByAttempt(ctx, event.AttemptID)
	if err != nil || len(fills) != 1 {
		t.Fatalf("canonical order fills = %+v err=%v, want exactly one", fills, err)
	}
	assertExecutionMarkPrice(t, "persisted order fill", fills[0].ExecutionMark, wantPrice)
	events, err := repo.ListLifecycleEvents(ctx, event.SessionID, 0, 10)
	if err != nil || len(events) != 1 {
		t.Fatalf("canonical lifecycle replay = %+v err=%v, want exactly one", events, err)
	}
	assertExecutionMarkPrice(t, "persisted lifecycle replay", events[0].FillDelta.ExecutionMark, wantPrice)
}

func assertExecutionMarkPrice(t *testing.T, label string, got *lifecycle.ExecutionMark, wantPrice string) {
	t.Helper()
	if got == nil || got.PriceDecimal != wantPrice {
		t.Fatalf("%s = %+v, want price %s", label, got, wantPrice)
	}
}
