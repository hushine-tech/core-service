package service

import (
	"context"
	"fmt"
	"time"

	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/order/repository"
)

type AttemptRecoveryScannerConfig struct {
	BatchSize int
}

type AttemptRecoveryScanner struct {
	service *OrderGRPCService
	store   repository.RecoveringAttemptStore
	cfg     AttemptRecoveryScannerConfig
}

type venueScopedAttemptRecoveryMetaGetter interface {
	GetForVenue(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) (portfoliometa.Meta, error)
}

func NewAttemptRecoveryScanner(service *OrderGRPCService, store repository.RecoveringAttemptStore, cfg AttemptRecoveryScannerConfig) *AttemptRecoveryScanner {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 50
	}
	return &AttemptRecoveryScanner{service: service, store: store, cfg: cfg}
}

func (s *AttemptRecoveryScanner) ScanOnce(ctx context.Context, now time.Time) (int, error) {
	if s == nil || s.service == nil || s.store == nil {
		return 0, fmt.Errorf("recovering attempt scanner is not configured")
	}
	now = now.UTC()
	attempts, err := s.store.ListDueRecoveringAttempts(ctx, now, s.cfg.BatchSize)
	if err != nil {
		return 0, err
	}
	completed := 0
	for _, attempt := range attempts {
		if attempt.RecoveryDeadlineAt != nil && !now.Before(*attempt.RecoveryDeadlineAt) {
			if err := s.service.expireAttemptRecovery(ctx, attempt, now); err != nil {
				return completed, err
			}
			completed++
			continue
		}
		scoped, ok := s.service.metaGetter.(venueScopedAttemptRecoveryMetaGetter)
		if !ok {
			if err := s.service.deferAttemptRecovery(ctx, attempt, now, fmt.Errorf("venue-scoped recovery metadata is unavailable")); err != nil {
				return completed, err
			}
			continue
		}
		meta, err := scoped.GetForVenue(ctx, attempt.PortfolioID, attempt.VenueID, attempt.Exchange, attempt.Environment, attempt.Market)
		if err != nil {
			if deferErr := s.service.deferAttemptRecovery(ctx, attempt, now, err); deferErr != nil {
				return completed, deferErr
			}
			continue
		}
		if meta.VenueID != attempt.VenueID || meta.Environment != attempt.Environment ||
			meta.Exchange != attempt.Exchange || meta.Market != attempt.Market {
			if err := s.service.deferAttemptRecovery(ctx, attempt, now, fmt.Errorf("authoritative recovery route does not match persisted attempt")); err != nil {
				return completed, err
			}
			continue
		}
		resp, err := s.service.resolveAttemptAt(ctx, meta, attempt, attempt.StrategyID, attempt.SessionID, attempt.Market, now)
		if err != nil {
			return completed, err
		}
		switch resp.GetAttemptStatus() {
		case attemptStatusRecovered, attemptStatusRecoveryFailed, attemptStatusFailed:
			completed++
		}
	}
	return completed, nil
}
