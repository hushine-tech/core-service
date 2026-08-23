package notification

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/repository"
)

// StrategyLeverageOutboxRepository is intentionally narrow: the uniquely
// keyed durable event is the exactly-once boundary, while claim fencing and a
// retry delay prevent ordinary duplicate Telegram sends. A process crash after
// Telegram accepts a send but before completion is recorded remains the
// unavoidable transport ambiguity.
type StrategyLeverageOutboxRepository interface {
	ClaimStrategyLeverageNotification(ctx context.Context, dedupeKey string, now, staleBefore time.Time) (domain.StrategyLeverageNotification, error)
	ListStrategyLeverageNotificationsDue(ctx context.Context, now, staleBefore time.Time, limit int) ([]string, error)
	CompleteStrategyLeverageNotification(ctx context.Context, dedupeKey, claimToken string, delivered bool, lastError string, nextAttemptAt, completedAt time.Time) error
}

type strategyLaunchLeaseRecoveryRepository interface {
	RecoverExpiredStrategyLaunches(ctx context.Context, now time.Time, limit int) (int, error)
}

type StrategyLeverageOutboxConfig struct {
	ClaimTTL   time.Duration
	RetryDelay time.Duration
	BatchSize  int
	Interval   time.Duration
	OnError    func(error)
}

type StrategyLeverageOutboxDrainer struct {
	repo    StrategyLeverageOutboxRepository
	service *Service
	cfg     StrategyLeverageOutboxConfig
	now     func() time.Time
}

func NewStrategyLeverageOutboxDrainer(repo StrategyLeverageOutboxRepository, service *Service, cfg StrategyLeverageOutboxConfig, now func() time.Time) *StrategyLeverageOutboxDrainer {
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = 5 * time.Minute
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = time.Minute
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 50
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 15 * time.Second
	}
	if now == nil {
		now = time.Now
	}
	return &StrategyLeverageOutboxDrainer{repo: repo, service: service, cfg: cfg, now: now}
}

func (d *StrategyLeverageOutboxDrainer) DrainOne(ctx context.Context, dedupeKey string) error {
	if d == nil || d.repo == nil || d.service == nil {
		return nil
	}
	now := d.now().UTC()
	record, err := d.repo.ClaimStrategyLeverageNotification(ctx, strings.TrimSpace(dedupeKey), now, now.Add(-d.cfg.ClaimTTL))
	if errors.Is(err, repository.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	event := strategyLeverageNotificationEvent(record)
	outcome, deliveryErr := d.service.DeliverEventOutcome(ctx, event)
	lastError := strings.TrimSpace(outcome.Reason)
	if deliveryErr != nil && lastError == "" {
		lastError = "notification delivery failed"
	}
	if completeErr := d.repo.CompleteStrategyLeverageNotification(
		ctx, record.DedupeKey, record.ClaimToken, outcome.Delivered,
		lastError, now.Add(d.cfg.RetryDelay), now,
	); completeErr != nil {
		return completeErr
	}
	return deliveryErr
}

func (d *StrategyLeverageOutboxDrainer) DrainPending(ctx context.Context) (int, error) {
	if d == nil || d.repo == nil || d.service == nil {
		return 0, nil
	}
	now := d.now().UTC()
	keys, err := d.repo.ListStrategyLeverageNotificationsDue(ctx, now, now.Add(-d.cfg.ClaimTTL), d.cfg.BatchSize)
	if err != nil {
		return 0, err
	}
	drained := 0
	for _, key := range keys {
		if err := d.DrainOne(ctx, key); err != nil {
			return drained, err
		}
		drained++
	}
	return drained, nil
}

func (d *StrategyLeverageOutboxDrainer) Run(ctx context.Context) error {
	if d == nil {
		return nil
	}
	d.runCycle(ctx)
	ticker := time.NewTicker(d.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			d.runCycle(ctx)
		}
	}
}

func (d *StrategyLeverageOutboxDrainer) runCycle(ctx context.Context) {
	if recoveryRepo, ok := d.repo.(strategyLaunchLeaseRecoveryRepository); ok {
		if _, err := recoveryRepo.RecoverExpiredStrategyLaunches(
			ctx,
			d.now().UTC(),
			d.cfg.BatchSize,
		); err != nil {
			d.reportError(fmt.Errorf("recover expired strategy launches: %w", err))
		}
	}
	if _, err := d.DrainPending(ctx); err != nil {
		d.reportError(fmt.Errorf("drain strategy leverage notifications: %w", err))
	}
}

func (d *StrategyLeverageOutboxDrainer) reportError(err error) {
	if err != nil && d != nil && d.cfg.OnError != nil {
		d.cfg.OnError(err)
	}
}

func strategyLeverageNotificationEvent(record domain.StrategyLeverageNotification) Event {
	symbols := strings.Join(record.AffectedSymbols, ", ")
	return Event{
		SchemaVersion: SchemaVersion, UserID: record.UserID,
		Category: CategorySystem, EventType: record.EventType,
		Severity: SeverityError, SourceService: "core-service",
		PortfolioID: record.PortfolioID,
		Title:       "Strategy leverage rollback requires recovery",
		Message:     fmt.Sprintf("Launch operation %s could not restore Futures leverage for %s.", record.OperationID, symbols),
		DedupeKey:   record.DedupeKey,
		Metadata: map[string]string{
			"launch_operation_id": record.OperationID,
			"affected_symbols":    strings.Join(record.AffectedSymbols, ","),
		},
	}
}
