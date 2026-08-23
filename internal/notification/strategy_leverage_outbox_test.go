package notification

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
)

type fakeStrategyLeverageOutbox struct {
	mu            sync.Mutex
	records       map[string]domain.StrategyLeverageNotification
	listErr       error
	recoverErr    error
	recoveryCalls int
}

func (f *fakeStrategyLeverageOutbox) RecoverExpiredStrategyLaunches(_ context.Context, _ time.Time, _ int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recoveryCalls++
	return 0, f.recoverErr
}

func (f *fakeStrategyLeverageOutbox) ClaimStrategyLeverageNotification(_ context.Context, dedupeKey string, now, staleBefore time.Time) (domain.StrategyLeverageNotification, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	record, ok := f.records[dedupeKey]
	if !ok || record.Status == domain.StrategyLeverageNotificationDelivered ||
		(record.Status == domain.StrategyLeverageNotificationRetry && record.NextAttemptAt.After(now)) ||
		(record.Status == domain.StrategyLeverageNotificationDelivering && record.ClaimedAt != nil && record.ClaimedAt.After(staleBefore)) {
		return domain.StrategyLeverageNotification{}, repository.ErrNotFound
	}
	record.Status = domain.StrategyLeverageNotificationDelivering
	record.ClaimToken = "claim-1"
	record.AttemptCount++
	claimedAt := now
	record.ClaimedAt = &claimedAt
	f.records[dedupeKey] = record
	return record, nil
}

func (f *fakeStrategyLeverageOutbox) ListStrategyLeverageNotificationsDue(_ context.Context, _ time.Time, _ time.Time, _ int) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	keys := make([]string, 0, len(f.records))
	for key := range f.records {
		keys = append(keys, key)
	}
	return keys, nil
}

func TestStrategyLeverageOutboxDrainerReportsBackgroundErrorsAndKeepsRunning(t *testing.T) {
	wantErr := errors.New("outbox list unavailable")
	outbox := &fakeStrategyLeverageOutbox{
		records: map[string]domain.StrategyLeverageNotification{},
		listErr: wantErr,
	}
	reported := make(chan error, 1)
	drainer := NewStrategyLeverageOutboxDrainer(
		outbox,
		NewService(&fakeRepo{}, &fakeSender{}, Config{}, time.Now),
		StrategyLeverageOutboxConfig{
			Interval: time.Hour,
			OnError: func(err error) {
				reported <- err
			},
		},
		time.Now,
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- drainer.Run(ctx) }()

	select {
	case gotErr := <-reported:
		if !errors.Is(gotErr, wantErr) {
			t.Fatalf("reported error = %v, want %v", gotErr, wantErr)
		}
	case <-time.After(time.Second):
		t.Fatal("background drain error was not reported")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run after reported error: %v", err)
	}
}

func TestStrategyLeverageOutboxDrainerReportsExpiredLaunchRecoveryErrors(t *testing.T) {
	wantErr := errors.New("launch recovery unavailable")
	outbox := &fakeStrategyLeverageOutbox{
		records:    map[string]domain.StrategyLeverageNotification{},
		recoverErr: wantErr,
	}
	reported := make(chan error, 1)
	drainer := NewStrategyLeverageOutboxDrainer(
		outbox,
		NewService(&fakeRepo{}, &fakeSender{}, Config{}, time.Now),
		StrategyLeverageOutboxConfig{
			Interval: time.Hour,
			OnError:  func(err error) { reported <- err },
		},
		time.Now,
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- drainer.Run(ctx) }()

	select {
	case gotErr := <-reported:
		if !errors.Is(gotErr, wantErr) {
			t.Fatalf("reported recovery error = %v, want %v", gotErr, wantErr)
		}
	case <-time.After(time.Second):
		t.Fatal("expired launch recovery error was not reported")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run after recovery error: %v", err)
	}
}

func (f *fakeStrategyLeverageOutbox) CompleteStrategyLeverageNotification(_ context.Context, dedupeKey, claimToken string, delivered bool, lastError string, nextAttemptAt, completedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	record, ok := f.records[dedupeKey]
	if !ok || record.Status != domain.StrategyLeverageNotificationDelivering || record.ClaimToken != claimToken {
		return repository.ErrConflict
	}
	record.ClaimToken = ""
	record.ClaimedAt = nil
	record.LastError = lastError
	if delivered {
		record.Status = domain.StrategyLeverageNotificationDelivered
		record.DeliveredAt = &completedAt
	} else {
		record.Status = domain.StrategyLeverageNotificationRetry
		record.NextAttemptAt = nextAttemptAt
	}
	f.records[dedupeKey] = record
	return nil
}

func (f *fakeStrategyLeverageOutbox) snapshot(key string) domain.StrategyLeverageNotification {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records[key]
}

func TestStrategyLeverageOutboxDrainerDeliversPersistedEventOnce(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	operationID := "launch-durable-once"
	outbox := &fakeStrategyLeverageOutbox{records: map[string]domain.StrategyLeverageNotification{
		operationID: {
			DedupeKey: operationID, OperationID: operationID,
			UserID: 42, PortfolioID: 11,
			EventType:       EventStrategyLeverageRollbackFailed,
			AffectedSymbols: []string{"BTCUSDT", "ETHUSDT"},
			Status:          domain.StrategyLeverageNotificationPending,
		},
	}}
	deliveryRepo := &fakeRepo{
		user:     domain.User{ID: 42, PlanCode: "pro"},
		settings: domain.NotificationSettings{UserID: 42, Enabled: true, SystemEnabled: true},
		channel:  domain.NotificationChannel{UserID: 42, Channel: domain.NotificationChannelTelegram, Status: domain.NotificationChannelStatusBound, TargetID: "chat-1"},
		plan:     domain.NotificationPlan{PlanCode: "pro", NotificationEnabled: true, AllowSystem: true},
	}
	sender := &fakeSender{}
	drainer := NewStrategyLeverageOutboxDrainer(outbox, NewService(deliveryRepo, sender, Config{}, func() time.Time { return now }), StrategyLeverageOutboxConfig{}, func() time.Time { return now })

	if err := drainer.DrainOne(context.Background(), operationID); err != nil {
		t.Fatalf("first drain: %v", err)
	}
	if err := drainer.DrainOne(context.Background(), operationID); err != nil {
		t.Fatalf("second drain: %v", err)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("Telegram sends = %d, want exactly one", len(sender.sent))
	}
	message := sender.sent[0]
	for _, required := range []string{operationID, "BTCUSDT", "ETHUSDT"} {
		if !strings.Contains(message, required) {
			t.Fatalf("persisted notification missing %q: %q", required, message)
		}
	}
	for _, forbidden := range []string{"session-", "strategy-", "credential", "api_key", "fingerprint", "token", "http://", "https://"} {
		if strings.Contains(strings.ToLower(message), forbidden) {
			t.Fatalf("persisted notification contains forbidden value %q: %q", forbidden, message)
		}
	}
	stored := outbox.snapshot(operationID)
	if stored.Status != domain.StrategyLeverageNotificationDelivered || stored.DeliveredAt == nil || stored.AttemptCount != 1 {
		t.Fatalf("delivered outbox = %+v", stored)
	}
}

func TestStrategyLeverageOutboxDrainerRecordsFailureForRetry(t *testing.T) {
	now := time.Unix(200, 0).UTC()
	operationID := "launch-durable-retry"
	outbox := &fakeStrategyLeverageOutbox{records: map[string]domain.StrategyLeverageNotification{
		operationID: {
			DedupeKey: operationID, OperationID: operationID,
			UserID: 42, PortfolioID: 11,
			EventType:       EventStrategyLeverageRollbackFailed,
			AffectedSymbols: []string{"BTCUSDT"},
			Status:          domain.StrategyLeverageNotificationPending,
		},
	}}
	deliveryRepo := &fakeRepo{
		user:     domain.User{ID: 42, PlanCode: "pro"},
		settings: domain.NotificationSettings{UserID: 42, Enabled: true, SystemEnabled: true},
		channel:  domain.NotificationChannel{UserID: 42, Channel: domain.NotificationChannelTelegram, Status: domain.NotificationChannelStatusBound, TargetID: "chat-1"},
		plan:     domain.NotificationPlan{PlanCode: "pro", NotificationEnabled: true, AllowSystem: true},
	}
	drainer := NewStrategyLeverageOutboxDrainer(outbox, NewService(deliveryRepo, &fakeSender{err: errors.New("telegram timeout")}, Config{}, func() time.Time { return now }), StrategyLeverageOutboxConfig{RetryDelay: time.Minute}, func() time.Time { return now })

	if err := drainer.DrainOne(context.Background(), operationID); err != nil {
		t.Fatalf("drain delivery failure: %v", err)
	}
	stored := outbox.snapshot(operationID)
	if stored.Status != domain.StrategyLeverageNotificationRetry || stored.LastError != "notification delivery failed" || !stored.NextAttemptAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("retry outbox = %+v", stored)
	}
	if deliveryRepo.status != domain.NotificationDeliveryFailed || deliveryRepo.statusErr != "telegram timeout" {
		t.Fatalf("delivery failure status = %q/%q", deliveryRepo.status, deliveryRepo.statusErr)
	}
}
