package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/golang-lib/middleware/sqlmiddleware"
)

func lifecycleTestRepo(t *testing.T) (*TimescaleRepository, context.Context) {
	t.Helper()
	db, databaseName := openLifecycleTestDatabase(t)
	repo, err := prepareLifecycleTestRepository(db, databaseName, func(repo *TimescaleRepository) error {
		return repo.runMigrations()
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("prepare disposable order database: %v", err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	return repo, context.Background()
}

func openLifecycleTestDatabase(t *testing.T) (*sql.DB, string) {
	t.Helper()
	host := strings.TrimSpace(os.Getenv("ORDER_DATABASE_HOST"))
	databaseName := strings.TrimSpace(os.Getenv("ORDER_DATABASE_DBNAME"))
	if host == "" && databaseName == "" {
		t.Skip("skip: canonical ORDER_DATABASE_* fields are required for order lifecycle repository tests")
	}
	if err := validateLifecycleTestDatabaseName(databaseName); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	_ = cfg.ApplyEnvOverrides()
	dsn := cfg.OrderDatabase.DSN()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("open disposable order database: %v", err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("ping disposable order database: %v", err)
	}
	return db, databaseName
}

func prepareLifecycleTestRepository(db *sql.DB, databaseName string, migrate func(*TimescaleRepository) error) (*TimescaleRepository, error) {
	var connectedDatabase string
	if err := db.QueryRowContext(context.Background(), `SELECT current_database()`).Scan(&connectedDatabase); err != nil {
		return nil, fmt.Errorf("verify disposable order database: %w", err)
	}
	if connectedDatabase != databaseName {
		return nil, fmt.Errorf("connected order database = %q, want explicit disposable database %q", connectedDatabase, databaseName)
	}
	repo := &TimescaleRepository{db: db, sqlExec: sqlmiddleware.New(db, nil)}
	if err := migrate(repo); err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	return repo, nil
}

func validateLifecycleTestDatabaseName(databaseName string) error {
	databaseName = strings.TrimSpace(databaseName)
	if databaseName == "" || strings.EqualFold(databaseName, "order") {
		return fmt.Errorf("ORDER_DATABASE_DBNAME must name an explicit non-default disposable test database")
	}
	return nil
}

func TestLifecycleTestDatabaseNameGuard(t *testing.T) {
	for _, tc := range []struct {
		name         string
		databaseName string
		wantErr      bool
	}{
		{name: "empty", wantErr: true},
		{name: "default order database", databaseName: "order", wantErr: true},
		{name: "case-insensitive default", databaseName: " ORDER ", wantErr: true},
		{name: "explicit disposable database", databaseName: "hushine_execution_mark_test_20260905"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateLifecycleTestDatabaseName(tc.databaseName)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateLifecycleTestDatabaseName(%q) err=%v wantErr=%v", tc.databaseName, err, tc.wantErr)
			}
		})
	}
}

func TestLifecycleTestRepoRejectsMisroutedDatabaseBeforeMigration(t *testing.T) {
	db, databaseName := openLifecycleTestDatabase(t)
	defer func() { _ = db.Close() }()
	migrationReached := false
	repo, err := prepareLifecycleTestRepository(db, databaseName+"_misrouted", func(*TimescaleRepository) error {
		migrationReached = true
		return nil
	})
	if err == nil {
		if repo != nil {
			_ = repo.Close()
		}
		t.Fatal("misrouted database unexpectedly passed the identity check")
	}
	if migrationReached {
		t.Fatal("migration ran before the database identity mismatch was rejected")
	}
}

func lifecycleTestEvent(sessionID string, seq int) lifecycle.Event {
	now := time.Now().UTC().Add(time.Duration(seq) * time.Millisecond)
	return lifecycle.Event{
		SessionID:       sessionID,
		PortfolioID:     100 + int64(seq),
		VenueID:         200,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "BUY",
		IntentID:        fmt.Sprintf("intent-%s-%d", sessionID, seq),
		AttemptID:       fmt.Sprintf("attempt-%s-%d", sessionID, seq),
		OrderID:         fmt.Sprintf("order-%s-%d", sessionID, seq),
		ExchangeOrderID: fmt.Sprintf("exchange-order-%s-%d", sessionID, seq),
		ExchangeTradeID: fmt.Sprintf("trade-%s-%d", sessionID, seq),
		EventType:       "fill",
		EventSource:     lifecycle.EventSourceRESTRecovery,
		OrderStatus:     "FILLED",
		FillDelta: lifecycle.FillDelta{
			ExchangeTradeID:  fmt.Sprintf("trade-%s-%d", sessionID, seq),
			ExchangeOrderID:  fmt.Sprintf("exchange-order-%s-%d", sessionID, seq),
			Symbol:           "ETHUSDT",
			QtyDecimal:       "0.1",
			FillPriceDecimal: fmt.Sprintf("%d", 3000+seq),
			FeeDecimal:       "0.12",
			QuoteQtyDecimal:  fmt.Sprintf("300.%d", seq),
			FeeAsset:         "USDT",
			TradeTime:        now,
		},
		OrderState: lifecycle.OrderState{
			ExchangeOrderID:           fmt.Sprintf("exchange-order-%s-%d", sessionID, seq),
			Symbol:                    "ETHUSDT",
			Status:                    "FILLED",
			OrigQtyDecimal:            "0.1",
			ExecutedQtyDecimal:        "0.1",
			RemainingQtyDecimal:       "0",
			AvgPriceDecimal:           fmt.Sprintf("%d", 3000+seq),
			CumulativeQuoteQtyDecimal: fmt.Sprintf("300.%d", seq),
			UpdatedAt:                 now,
		},
		OccurredAt: now,
	}
}

func seedLifecycleLinkedOrder(t *testing.T, repo *TimescaleRepository, ctx context.Context, event lifecycle.Event) {
	t.Helper()
	price := "3000"
	intent := OrderIntent{
		IntentID: event.IntentID, Time: event.OccurredAt.Add(-3 * time.Second),
		PortfolioID: event.PortfolioID, VenueID: event.VenueID, UserID: event.PortfolioID + 1000,
		SessionID: event.SessionID, Environment: event.Environment, Exchange: event.Exchange, Market: event.Market,
		PositionSide: event.PositionSide, OrderType: 2, Symbol: event.OrderState.Symbol, Side: event.Side,
		RequestedQtyDecimal: "0.3", RequestedPriceDecimal: &price,
		Status: "REQUESTED",
	}
	if err := repo.UpsertOrderIntent(ctx, intent); err != nil {
		t.Fatalf("seed lifecycle intent: %v", err)
	}
	attempt := OrderAttempt{
		AttemptID: event.AttemptID, IntentID: event.IntentID, Time: event.OccurredAt.Add(-2 * time.Second),
		PortfolioID: intent.PortfolioID, VenueID: intent.VenueID, UserID: intent.UserID,
		SessionID: intent.SessionID, Environment: intent.Environment, Exchange: intent.Exchange, Market: intent.Market,
		PositionSide: intent.PositionSide, OrderType: intent.OrderType, Symbol: intent.Symbol, Side: intent.Side,
		RequestedQtyDecimal: "0.3", RequestedPriceDecimal: &price,
		MarkPriceDecimal: "3000", Status: "PENDING", ClientOrderID: "client-" + event.AttemptID,
	}
	if err := repo.CreateOrderAttempt(ctx, attempt); err != nil {
		t.Fatalf("seed lifecycle attempt: %v", err)
	}
	attempt.Status = "ACCEPTED"
	attempt.OrderID = event.OrderID
	attempt.ExchangeOrderID = event.ExchangeOrderID
	order := &Order{
		OrderID: event.OrderID, ExchangeOrderID: event.ExchangeOrderID, ClientOrderID: attempt.ClientOrderID,
		AttemptID: event.AttemptID, IntentID: event.IntentID, Time: event.OccurredAt.Add(-time.Second),
		PortfolioID: intent.PortfolioID, VenueID: intent.VenueID, UserID: intent.UserID,
		SessionID: intent.SessionID, Environment: intent.Environment, Exchange: intent.Exchange, Market: intent.Market,
		PositionSide: intent.PositionSide, Symbol: intent.Symbol, Side: intent.Side,
		OrigQtyDecimal: "0.3", ExecutedQtyDecimal: "0", RemainingQtyDecimal: "0.3", AvgPriceDecimal: "0", PriceDecimal: &price,
		CumulativeQuoteQtyDecimal: "0",
		Status:                    "NEW", RecoveryStatus: "OPEN",
	}
	if err := repo.FinalizeOrderAttempt(ctx, attempt, order, nil); err != nil {
		t.Fatalf("seed lifecycle order: %v", err)
	}
}

func lifecycleTestStateEvent(sessionID string, seq int) lifecycle.Event {
	now := time.Now().UTC().Truncate(time.Microsecond).Add(time.Duration(seq) * time.Millisecond)
	return lifecycle.Event{
		SessionID:       sessionID,
		PortfolioID:     100 + int64(seq),
		VenueID:         200,
		Environment:     2,
		Exchange:        1,
		Market:          2,
		PositionSide:    0,
		Side:            "BUY",
		IntentID:        fmt.Sprintf("intent-state-%s-%d", sessionID, seq),
		AttemptID:       fmt.Sprintf("attempt-state-%s-%d", sessionID, seq),
		OrderID:         fmt.Sprintf("order-state-%s-%d", sessionID, seq),
		ExchangeOrderID: fmt.Sprintf("exchange-order-state-%s", sessionID),
		EventType:       "terminal",
		EventSource:     lifecycle.EventSourceWebsocket,
		OrderStatus:     "CANCELED",
		OrderState: lifecycle.OrderState{
			ExchangeOrderID:           fmt.Sprintf("exchange-order-state-%s", sessionID),
			Symbol:                    "ETHUSDT",
			Status:                    "CANCELED",
			OrigQtyDecimal:            "0.3",
			ExecutedQtyDecimal:        "0.1",
			RemainingQtyDecimal:       "0.2",
			AvgPriceDecimal:           "3000",
			CumulativeQuoteQtyDecimal: "300",
			UpdatedAt:                 now,
		},
		OccurredAt: now,
	}
}

func TestSaveLifecycleEventPersistsFillDelta(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-persist-%d", time.Now().UnixNano())
	event := lifecycleTestEvent(sessionID, 1)
	seedLifecycleLinkedOrder(t, repo, ctx, event)
	saved, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("SaveLifecycleEvent: %v", err)
	}
	if saved.EventID == 0 || saved.CreatedAt.IsZero() {
		t.Fatalf("saved event missing generated fields: %+v", saved)
	}

	events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events len = %d, want 1", len(events))
	}
	got := events[0]
	if got.FillDelta.ExchangeTradeID != saved.ExchangeTradeID || got.FillDelta.FillPriceDecimal == "" || got.OrderState.Status != "FILLED" {
		t.Fatalf("event payload not persisted: %+v", got)
	}
	if got.Environment != 2 || got.Exchange != 1 || got.Market != 2 || got.PositionSide != 0 || got.Side != "BUY" {
		t.Fatalf("route facts not persisted: %+v", got)
	}
	if got.EventSource != lifecycle.EventSourceRESTRecovery {
		t.Fatalf("event_source = %q, want %s", got.EventSource, lifecycle.EventSourceRESTRecovery)
	}
}

func TestSaveLifecycleEventPersistsEventWhenOrderAndFillAlreadyFinalized(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-finalized-before-event-%d", time.Now().UnixNano())
	event := lifecycleTestEvent(sessionID, 1)
	seedLifecycleLinkedOrder(t, repo, ctx, event)
	if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
		t.Fatalf("seed finalized order and fill: %v", err)
	}
	if _, err := repo.db.ExecContext(ctx,
		"DELETE FROM order_lifecycle_events WHERE session_id = $1", sessionID); err != nil {
		t.Fatalf("remove seeded lifecycle delivery: %v", err)
	}

	saved, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("SaveLifecycleEvent after finalization: %v", err)
	}
	if saved.EventID == 0 {
		t.Fatalf("finalized order fill was not made available to lifecycle consumers: %+v", saved)
	}
	events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 || events[0].ExchangeTradeID != event.ExchangeTradeID {
		t.Fatalf("events = %+v, want the finalized fill lifecycle event", events)
	}
}

func TestSaveLifecycleEventPersistsLiquidationAsOneCanonicalFill(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-liquidation-%d", time.Now().UnixNano())
	event := lifecycleTestEvent(sessionID, 1)
	event.EventType = "liquidation"
	seedLifecycleLinkedOrder(t, repo, ctx, event)

	first, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("SaveLifecycleEvent liquidation: %v", err)
	}
	second, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("replay liquidation: %v", err)
	}
	if first.EventID == 0 || second.EventID != first.EventID {
		t.Fatalf("replay event IDs = %d/%d, want one durable event", first.EventID, second.EventID)
	}

	events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 || events[0].EventType != "liquidation" {
		t.Fatalf("events = %+v, want one liquidation", events)
	}
	fills, total, err := repo.QueryOrderFillsPaginated(ctx, event.PortfolioID+1000, event.PortfolioID, 0, sessionID, event.IntentID, event.AttemptID, event.OrderID, 10, 0)
	if err != nil {
		t.Fatalf("QueryOrderFillsPaginated: %v", err)
	}
	if total != 1 || len(fills) != 1 || fills[0].ExchangeTradeID != event.ExchangeTradeID {
		t.Fatalf("fills total=%d rows=%+v, want one canonical liquidation fill", total, fills)
	}
}

func TestRecoverySignalSerializesBothLifecycleInterleavings(t *testing.T) {
	for _, signalFirst := range []bool{true, false} {
		name := "fill first"
		if signalFirst {
			name = "signal first"
		}
		t.Run(name, func(t *testing.T) {
			repo, ctx := lifecycleTestRepo(t)
			sessionID := fmt.Sprintf("recovery-race-%t-%d", signalFirst, time.Now().UnixNano())
			event := lifecycleTestEvent(sessionID, 1)
			seedLifecycleLinkedOrder(t, repo, ctx, event)
			signal := lifecycle.RecoverySignal{
				OrderID: event.OrderID, VenueID: event.VenueID, Exchange: event.Exchange, Market: event.Market,
				Symbol: event.FillDelta.Symbol, ExchangeOrderID: event.ExchangeOrderID,
				ExchangeTradeID: event.ExchangeTradeID, EventType: "liquidation", ExchangeEventTime: event.OccurredAt,
			}
			if signalFirst {
				if err := repo.SaveRecoverySignal(ctx, signal); err != nil {
					t.Fatalf("SaveRecoverySignal first: %v", err)
				}
				if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
					t.Fatalf("SaveLifecycleEvent second: %v", err)
				}
			} else {
				if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
					t.Fatalf("SaveLifecycleEvent first: %v", err)
				}
				if err := repo.SaveRecoverySignal(ctx, signal); err != nil {
					t.Fatalf("SaveRecoverySignal second: %v", err)
				}
			}

			events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
			if err != nil {
				t.Fatalf("ListLifecycleEvents: %v", err)
			}
			if len(events) != 1 || events[0].EventType != "liquidation" {
				t.Fatalf("events = %+v, want one promoted liquidation", events)
			}
			fills, total, err := repo.QueryOrderFillsPaginated(ctx, event.PortfolioID+1000, event.PortfolioID, 0, sessionID, event.IntentID, event.AttemptID, event.OrderID, 10, 0)
			if err != nil {
				t.Fatalf("QueryOrderFillsPaginated: %v", err)
			}
			if total != 1 || len(fills) != 1 || fills[0].ExchangeTradeID != event.ExchangeTradeID {
				t.Fatalf("fills total=%d rows=%+v, want one canonical fill", total, fills)
			}
			pending, err := repo.ListPendingRecoverySignals(ctx, event.OrderID)
			if err != nil || len(pending) != 0 {
				t.Fatalf("pending signals = %+v err=%v, want consumed in promotion transaction", pending, err)
			}
		})
	}
}

func TestRecoveryResolutionSerializesWithLateUnmatchedSignal(t *testing.T) {
	for _, signalFirst := range []bool{true, false} {
		name := "resolve first"
		if signalFirst {
			name = "signal first"
		}
		t.Run(name, func(t *testing.T) {
			repo, ctx := lifecycleTestRepo(t)
			sessionID := fmt.Sprintf("late-recovery-signal-%t-%d", signalFirst, time.Now().UnixNano())
			event := lifecycleTestEvent(sessionID, 1)
			seedLifecycleLinkedOrder(t, repo, ctx, event)
			state := event.OrderState
			state.Status = "FILLED"
			state.RemainingQtyDecimal = "0"
			state.UpdatedAt = event.OccurredAt
			signal := lifecycle.RecoverySignal{
				OrderID: event.OrderID, VenueID: event.VenueID, Exchange: event.Exchange, Market: event.Market,
				Symbol: event.FillDelta.Symbol, ExchangeOrderID: event.ExchangeOrderID,
				ExchangeTradeID: event.ExchangeTradeID + "-late", EventType: "liquidation", ExchangeEventTime: event.OccurredAt,
			}

			if signalFirst {
				if err := repo.SaveRecoverySignal(ctx, signal); err != nil {
					t.Fatalf("SaveRecoverySignal first: %v", err)
				}
				if err := repo.MarkRecoveryResolved(ctx, event.OrderID, state, state.UpdatedAt); !errors.Is(err, lifecycle.ErrPendingRecoverySignal) {
					t.Fatalf("MarkRecoveryResolved err=%v, want ErrPendingRecoverySignal", err)
				}
			} else {
				if err := repo.MarkRecoveryResolved(ctx, event.OrderID, state, state.UpdatedAt); err != nil {
					t.Fatalf("MarkRecoveryResolved first: %v", err)
				}
				if err := repo.SaveRecoverySignal(ctx, signal); err != nil {
					t.Fatalf("SaveRecoverySignal second: %v", err)
				}
			}

			pending, err := repo.ListPendingRecoverySignals(ctx, event.OrderID)
			if err != nil || len(pending) != 1 || pending[0].ExchangeTradeID != signal.ExchangeTradeID {
				t.Fatalf("pending=%+v err=%v, want late unmatched signal retained", pending, err)
			}
			got, err := repo.FindOrderByAttempt(ctx, event.AttemptID)
			if err != nil {
				t.Fatalf("FindOrderByAttempt: %v", err)
			}
			if got.RecoveryStatus != "RECOVERING" || got.NextCheckAt == nil {
				t.Fatalf("recovery fields=%+v, want durable retry eligibility", got)
			}
		})
	}
}

func TestRecoveryStaysEligibleUntilEverySignalClassificationIsDurable(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("recovery-signal-set-%d", time.Now().UnixNano())
	first := lifecycleTestEvent(sessionID, 1)
	seedLifecycleLinkedOrder(t, repo, ctx, first)
	second := first
	second.ExchangeTradeID = first.ExchangeTradeID + "-2"
	second.FillDelta.ExchangeTradeID = second.ExchangeTradeID
	second.FillDelta.QtyDecimal = "0.1"
	second.FillDelta.QuoteQtyDecimal = "300.2"
	second.FillDelta.TradeTime = first.FillDelta.TradeTime.Add(time.Millisecond)
	second.OccurredAt = second.FillDelta.TradeTime
	second.OrderState.OrigQtyDecimal = "0.2"
	second.OrderState.ExecutedQtyDecimal = "0.2"
	second.OrderState.CumulativeQuoteQtyDecimal = "600.3"
	second.OrderState.UpdatedAt = second.OccurredAt
	first.OrderState = second.OrderState
	first.OrderState.UpdatedAt = first.OccurredAt

	for _, event := range []lifecycle.Event{first, second} {
		if err := repo.SaveRecoverySignal(ctx, lifecycle.RecoverySignal{
			OrderID: event.OrderID, VenueID: event.VenueID, Exchange: event.Exchange, Market: event.Market,
			Symbol: event.FillDelta.Symbol, ExchangeOrderID: event.ExchangeOrderID,
			ExchangeTradeID: event.ExchangeTradeID, EventType: "liquidation", ExchangeEventTime: event.OccurredAt,
		}); err != nil {
			t.Fatalf("SaveRecoverySignal(%s): %v", event.ExchangeTradeID, err)
		}
	}
	if _, err := repo.SaveLifecycleEvent(ctx, first); err != nil {
		t.Fatalf("SaveLifecycleEvent first: %v", err)
	}
	got, err := repo.FindOrderByAttempt(ctx, first.AttemptID)
	if err != nil {
		t.Fatalf("FindOrderByAttempt after first fill: %v", err)
	}
	if got.RecoveryStatus != "RECOVERING" || got.NextCheckAt == nil {
		t.Fatalf("remaining signal lost retry eligibility: %+v", got)
	}
	if err := repo.MarkRecoveryResolved(ctx, first.OrderID, first.OrderState, first.OccurredAt); !errors.Is(err, lifecycle.ErrPendingRecoverySignal) {
		t.Fatalf("MarkRecoveryResolved err=%v, want pending signal guard", err)
	}
	if _, err := repo.SaveLifecycleEvent(ctx, second); err != nil {
		t.Fatalf("SaveLifecycleEvent second: %v", err)
	}
	pending, err := repo.ListPendingRecoverySignals(ctx, first.OrderID)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending=%+v err=%v, want full signal set durably classified", pending, err)
	}
}

func TestSaveLifecycleEventDeduplicatesExchangeTrade(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-dedupe-%d", time.Now().UnixNano())
	event := lifecycleTestEvent(sessionID, 1)
	seedLifecycleLinkedOrder(t, repo, ctx, event)

	first, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("first SaveLifecycleEvent: %v", err)
	}
	event.OrderStatus = "PARTIALLY_FILLED"
	event.FillDelta.FeeDecimal = "9.99"
	event.FillDelta.FeeMissing = true
	observed := event.FillDelta.TradeTime.Add(-time.Second)
	event.FillDelta.ExecutionMark = &lifecycle.ExecutionMark{PriceDecimal: "2999", ObservedAt: observed, ReceivedAt: observed.Add(time.Millisecond), Source: "binance_mark_price_stream_1s"}
	second, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("second SaveLifecycleEvent: %v", err)
	}
	if second.EventID != first.EventID {
		t.Fatalf("duplicate trade produced new event_id: first=%d second=%d", first.EventID, second.EventID)
	}
	event.FillDelta.ExecutionMark = &lifecycle.ExecutionMark{PriceDecimal: "3001", ObservedAt: observed.Add(time.Second), ReceivedAt: observed.Add(time.Second + time.Millisecond), Source: "binance_mark_price_stream_1s"}
	if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
		t.Fatalf("third SaveLifecycleEvent: %v", err)
	}

	events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events len = %d, want 1", len(events))
	}
	if events[0].FillDelta.FeeMissing || events[0].FillDelta.FeeDecimal == "9.99" || events[0].OrderStatus != "FILLED" {
		t.Fatalf("duplicate trade mutated the original lifecycle payload: %+v", events[0])
	}
	if events[0].FillDelta.ExecutionMark == nil || events[0].FillDelta.ExecutionMark.PriceDecimal != "2999" {
		t.Fatalf("lifecycle first valid execution mark = %+v, want 2999", events[0].FillDelta.ExecutionMark)
	}
	fills, err := repo.ListOrderFillsByAttempt(ctx, event.AttemptID)
	if err != nil || len(fills) != 1 || fills[0].ExecutionMark == nil || fills[0].ExecutionMark.PriceDecimal != "2999" {
		t.Fatalf("persisted first valid execution mark fills=%+v err=%v", fills, err)
	}
}

func TestSaveLifecycleEventBackfillsOrderFillForRecoveryEvent(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	seed := time.Now().UnixNano()
	sessionID := fmt.Sprintf("life-fill-backfill-%d", seed)
	intentID := fmt.Sprintf("intent-%d", seed)
	attemptID := fmt.Sprintf("attempt-%d", seed)
	orderID := fmt.Sprintf("order-%d", seed)
	exchangeOrderID := fmt.Sprintf("exchange-%d", seed)
	tradeID := fmt.Sprintf("trade-%d", seed)
	baseTime := time.Date(2026, 6, 13, 12, 30, 0, 0, time.UTC)

	intent := OrderIntent{
		IntentID:              intentID,
		Time:                  baseTime,
		PortfolioID:           1001,
		VenueID:               2001,
		UserID:                3001,
		StrategyID:            4001,
		SessionID:             sessionID,
		Environment:           2,
		Exchange:              1,
		Market:                2,
		PositionSide:          0,
		OrderType:             2,
		Symbol:                "ETHUSDT",
		Side:                  "BUY",
		RequestedQtyDecimal:   "0.5",
		RequestedPriceDecimal: cloneDecimalString("3000"),
		Status:                "REQUESTED",
	}
	if err := repo.UpsertOrderIntent(ctx, intent); err != nil {
		t.Fatalf("UpsertOrderIntent: %v", err)
	}

	attempt := OrderAttempt{
		AttemptID:             attemptID,
		IntentID:              intentID,
		Time:                  baseTime.Add(time.Second),
		PortfolioID:           intent.PortfolioID,
		VenueID:               intent.VenueID,
		UserID:                intent.UserID,
		StrategyID:            intent.StrategyID,
		SessionID:             sessionID,
		Environment:           intent.Environment,
		Exchange:              intent.Exchange,
		Market:                intent.Market,
		PositionSide:          intent.PositionSide,
		OrderType:             intent.OrderType,
		Symbol:                intent.Symbol,
		Side:                  intent.Side,
		RequestedQtyDecimal:   intent.RequestedQtyDecimal,
		RequestedPriceDecimal: cloneDecimalString("3000"),
		MarkPriceDecimal:      "3000",
		Status:                "PENDING",
		ClientOrderID:         fmt.Sprintf("client-%d", seed),
	}
	if err := repo.CreateOrderAttempt(ctx, attempt); err != nil {
		t.Fatalf("CreateOrderAttempt: %v", err)
	}

	attempt.Status = "ACCEPTED"
	attempt.OrderID = orderID
	attempt.ExchangeOrderID = exchangeOrderID
	order := &Order{
		OrderID:                   orderID,
		ExchangeOrderID:           exchangeOrderID,
		ClientOrderID:             attempt.ClientOrderID,
		AttemptID:                 attemptID,
		IntentID:                  intentID,
		Time:                      baseTime.Add(2 * time.Second),
		PortfolioID:               intent.PortfolioID,
		VenueID:                   intent.VenueID,
		UserID:                    intent.UserID,
		StrategyID:                intent.StrategyID,
		SessionID:                 sessionID,
		Environment:               intent.Environment,
		Exchange:                  intent.Exchange,
		Market:                    intent.Market,
		PositionSide:              intent.PositionSide,
		Symbol:                    intent.Symbol,
		Side:                      intent.Side,
		OrigQtyDecimal:            "0.5",
		ExecutedQtyDecimal:        "0.2",
		RemainingQtyDecimal:       "0.3",
		AvgPriceDecimal:           "3000",
		PriceDecimal:              cloneDecimalString("3000"),
		CumulativeQuoteQtyDecimal: "600",
		Status:                    "PARTIALLY_FILLED",
		RecoveryStatus:            "PARTIALLY_FILLED",
	}
	if err := repo.FinalizeOrderAttempt(ctx, attempt, order, nil); err != nil {
		t.Fatalf("FinalizeOrderAttempt: %v", err)
	}

	event := lifecycle.Event{
		SessionID:       sessionID,
		PortfolioID:     intent.PortfolioID,
		VenueID:         intent.VenueID,
		Environment:     intent.Environment,
		Exchange:        intent.Exchange,
		Market:          intent.Market,
		PositionSide:    intent.PositionSide,
		Side:            intent.Side,
		IntentID:        intentID,
		AttemptID:       attemptID,
		OrderID:         orderID,
		ExchangeOrderID: exchangeOrderID,
		ExchangeTradeID: tradeID,
		EventType:       "fill",
		EventSource:     lifecycle.EventSourceRESTRecovery,
		OrderStatus:     "FILLED",
		FillDelta: lifecycle.FillDelta{
			ExchangeTradeID:  tradeID,
			ExchangeOrderID:  exchangeOrderID,
			Symbol:           intent.Symbol,
			QtyDecimal:       "0.3",
			FillPriceDecimal: "3010",
			FeeDecimal:       "0.3612",
			QuoteQtyDecimal:  "903",
			FeeAsset:         "USDT",
			TradeTime:        baseTime.Add(3 * time.Second),
		},
		OrderState: lifecycle.OrderState{
			ExchangeOrderID:           exchangeOrderID,
			ClientOrderID:             attempt.ClientOrderID,
			Symbol:                    intent.Symbol,
			Status:                    "FILLED",
			OrigQtyDecimal:            "0.5",
			ExecutedQtyDecimal:        "0.5",
			RemainingQtyDecimal:       "0",
			AvgPriceDecimal:           "3006",
			PriceDecimal:              cloneDecimalString("3000"),
			CumulativeQuoteQtyDecimal: "1503",
			UpdatedAt:                 baseTime.Add(3 * time.Second),
		},
		OccurredAt: baseTime.Add(3 * time.Second),
	}
	if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
		t.Fatalf("SaveLifecycleEvent: %v", err)
	}

	fills, total, err := repo.QueryOrderFillsPaginated(ctx, intent.UserID, intent.PortfolioID, intent.StrategyID, sessionID, intentID, attemptID, orderID, 10, 0)
	if err != nil {
		t.Fatalf("QueryOrderFillsPaginated: %v", err)
	}
	if total != 1 || len(fills) != 1 {
		t.Fatalf("fills total=%d len=%d, want 1/1", total, len(fills))
	}
	if fills[0].AttemptID != attemptID || fills[0].OrderID != orderID || fills[0].ExchangeTradeID != tradeID {
		t.Fatalf("backfilled fill = %+v, want recovered trade on original attempt/order", fills[0])
	}
	assertDecimalEqual(t, "backfilled fill quantity", fills[0].QtyDecimal, "0.3")

	event.FillDelta.FeeDecimal = "0.42"
	event.OrderStatus = "FILLED"
	if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
		t.Fatalf("second SaveLifecycleEvent: %v", err)
	}
	fills, total, err = repo.QueryOrderFillsPaginated(ctx, intent.UserID, intent.PortfolioID, intent.StrategyID, sessionID, intentID, attemptID, orderID, 10, 0)
	if err != nil {
		t.Fatalf("QueryOrderFillsPaginated after duplicate: %v", err)
	}
	if total != 1 || len(fills) != 1 {
		t.Fatalf("duplicate lifecycle fill should be a no-op, total=%d fills=%+v", total, fills)
	}
	assertDecimalEqual(t, "duplicate lifecycle fill fee", fills[0].FeeDecimal, "0.3612")
}

func TestSaveLifecycleEventEnrichesMissingFeeOnce(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-fee-enrich-%d", time.Now().UnixNano())
	event := lifecycleTestEvent(sessionID, 1)
	event.FillDelta.FeeDecimal = "0"
	event.FillDelta.FeeAsset = ""
	event.FillDelta.FeeMissing = true
	seedLifecycleLinkedOrder(t, repo, ctx, event)
	first, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("save missing-fee lifecycle event: %v", err)
	}

	event.FillDelta.FeeDecimal = "0.12"
	event.FillDelta.FeeAsset = "USDT"
	event.FillDelta.FeeMissing = false
	second, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("enrich missing fee: %v", err)
	}
	if second.EventID != first.EventID {
		t.Fatalf("fee enrichment created a second lifecycle event: first=%d second=%d", first.EventID, second.EventID)
	}

	userID := event.PortfolioID + 1000
	fills, total, err := repo.QueryOrderFillsPaginated(ctx, userID, event.PortfolioID, 0, sessionID, event.IntentID, event.AttemptID, event.OrderID, 10, 0)
	if err != nil {
		t.Fatalf("query enriched fill: %v", err)
	}
	if total != 1 || len(fills) != 1 || fills[0].FeeAsset != "USDT" || fills[0].Status != "FILLED" {
		t.Fatalf("enriched fill total=%d fills=%+v", total, fills)
	}
	assertDecimalEqual(t, "enriched fill fee", fills[0].FeeDecimal, "0.12")

	event.FillDelta.FeeDecimal = "9.99"
	if _, err := repo.SaveLifecycleEvent(ctx, event); err != nil {
		t.Fatalf("replay completed fee: %v", err)
	}
	fills, _, err = repo.QueryOrderFillsPaginated(ctx, userID, event.PortfolioID, 0, sessionID, event.IntentID, event.AttemptID, event.OrderID, 10, 0)
	if err != nil || len(fills) != 1 {
		t.Fatalf("completed fee was mutated by replay: fills=%+v err=%v", fills, err)
	}
	assertDecimalEqual(t, "completed fee after replay", fills[0].FeeDecimal, "0.12")
}

func TestSaveLifecycleEventDeduplicatesOrderStateWithoutTradeID(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-state-dedupe-%d", time.Now().UnixNano())
	event := lifecycleTestStateEvent(sessionID, 1)
	seedLifecycleLinkedOrder(t, repo, ctx, event)

	first, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("first SaveLifecycleEvent: %v", err)
	}
	event.EventSource = lifecycle.EventSourceRESTRecovery
	event.OrderState.RemainingQtyDecimal = "0.15"
	second, err := repo.SaveLifecycleEvent(ctx, event)
	if err != nil {
		t.Fatalf("second SaveLifecycleEvent: %v", err)
	}
	if second.EventID != first.EventID {
		t.Fatalf("duplicate state event produced new event_id: first=%d second=%d", first.EventID, second.EventID)
	}

	events, err := repo.ListLifecycleEvents(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events len = %d, want 1", len(events))
	}
	if events[0].EventSource != lifecycle.EventSourceWebsocket || events[0].OrderState.RemainingQtyDecimal != "0.2" {
		t.Fatalf("duplicate state event mutated the original lifecycle payload: %+v", events[0])
	}
}

func TestListLifecycleEventsAfterCursor(t *testing.T) {
	repo, ctx := lifecycleTestRepo(t)
	sessionID := fmt.Sprintf("life-cursor-%d", time.Now().UnixNano())

	firstEvent := lifecycleTestEvent(sessionID, 1)
	secondEvent := lifecycleTestEvent(sessionID, 2)
	seedLifecycleLinkedOrder(t, repo, ctx, firstEvent)
	seedLifecycleLinkedOrder(t, repo, ctx, secondEvent)
	first, err := repo.SaveLifecycleEvent(ctx, firstEvent)
	if err != nil {
		t.Fatalf("first SaveLifecycleEvent: %v", err)
	}
	second, err := repo.SaveLifecycleEvent(ctx, secondEvent)
	if err != nil {
		t.Fatalf("second SaveLifecycleEvent: %v", err)
	}

	events, err := repo.ListLifecycleEvents(ctx, sessionID, first.EventID, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 || events[0].EventID != second.EventID {
		t.Fatalf("cursor events = %+v, want only event_id=%d", events, second.EventID)
	}
}
