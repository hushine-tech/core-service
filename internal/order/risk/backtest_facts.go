package risk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

var (
	ErrSpotRiskFactNotFound         = errors.New("Spot risk fact not found")
	ErrSpotBacktestFactsUnavailable = errors.New("SPOT_BACKTEST_FACTS_UNAVAILABLE")
)

type StoredSpotRiskFact struct {
	SnapshotID  string
	SessionID   string
	PortfolioID int64
	VenueID     int64
	UserID      int64
	Exchange    int32
	Environment int32
	Market      int32
	Symbol      string
	CapturedAt  time.Time
	Facts       SpotRiskFacts
}

type SpotRiskFactStore interface {
	SaveSpotRiskFact(ctx context.Context, record StoredSpotRiskFact) error
	LoadSpotRiskFact(ctx context.Context, snapshotID string) (StoredSpotRiskFact, error)
}

type BacktestSpotFactsReader struct {
	store  SpotRiskFactStore
	now    func() time.Time
	maxAge time.Duration
}

func NewBacktestSpotFactsReader(store SpotRiskFactStore, now func() time.Time, maxAge time.Duration) *BacktestSpotFactsReader {
	if now == nil {
		now = time.Now
	}
	if maxAge <= 0 {
		maxAge = 24 * time.Hour
	}
	return &BacktestSpotFactsReader{store: store, now: now, maxAge: maxAge}
}

func (r *BacktestSpotFactsReader) ReadSpotRiskFacts(ctx context.Context, req ReviewRequest) (SpotRiskFacts, error) {
	if domain.Environment(req.Environment) != domain.EnvironmentBacktest || r == nil || r.store == nil {
		return SpotRiskFacts{}, unavailableBacktestFacts("Backtest Spot fact store is unavailable")
	}
	snapshotID := strings.TrimSpace(req.SpotRiskSnapshotID)
	if snapshotID == "" || strings.TrimSpace(req.SessionID) == "" {
		return SpotRiskFacts{}, unavailableBacktestFacts("session_id and spot_risk_snapshot_id are required")
	}
	record, err := r.store.LoadSpotRiskFact(ctx, snapshotID)
	if err != nil {
		return SpotRiskFacts{}, unavailableBacktestFacts(err.Error())
	}
	if record.SnapshotID != snapshotID || record.SessionID != strings.TrimSpace(req.SessionID) ||
		record.PortfolioID != req.PortfolioID || record.VenueID != req.VenueID || record.UserID != req.UserID ||
		record.Exchange != req.Exchange || record.Environment != req.Environment || record.Market != req.Market ||
		!strings.EqualFold(strings.TrimSpace(record.Symbol), strings.TrimSpace(req.Symbol)) {
		return SpotRiskFacts{}, unavailableBacktestFacts("stored Spot facts do not belong to this Session route")
	}
	now := r.now().UTC()
	capturedAt := record.CapturedAt.UTC()
	if capturedAt.IsZero() || capturedAt.After(now.Add(time.Minute)) || now.Sub(capturedAt) > r.maxAge {
		return SpotRiskFacts{}, unavailableBacktestFacts("stored Spot facts are stale")
	}
	facts, err := cloneSpotRiskFacts(record.Facts)
	if err != nil {
		return SpotRiskFacts{}, unavailableBacktestFacts(err.Error())
	}
	facts.SnapshotID = snapshotID
	facts.CapturedAt = capturedAt
	if strings.TrimSpace(facts.ReferencePriceDecimal) == "" {
		facts.ReferencePriceDecimal = strings.TrimSpace(req.MarkPriceDecimal)
	}
	return facts, nil
}

func cloneSpotRiskFacts(facts SpotRiskFacts) (SpotRiskFacts, error) {
	raw, err := json.Marshal(facts)
	if err != nil {
		return SpotRiskFacts{}, fmt.Errorf("encode stored Spot risk facts: %w", err)
	}
	var clone SpotRiskFacts
	if err := json.Unmarshal(raw, &clone); err != nil {
		return SpotRiskFacts{}, fmt.Errorf("decode stored Spot risk facts: %w", err)
	}
	return clone, nil
}

func unavailableBacktestFacts(message string) error {
	return fmt.Errorf("%w: %s", ErrSpotBacktestFactsUnavailable, message)
}

type RoutedSpotFactsReader struct {
	remote   SpotFactsReader
	backtest SpotFactsReader
}

func NewRoutedSpotFactsReader(remote, backtest SpotFactsReader) RoutedSpotFactsReader {
	return RoutedSpotFactsReader{remote: remote, backtest: backtest}
}

func (r RoutedSpotFactsReader) ReadSpotRiskFacts(ctx context.Context, req ReviewRequest) (SpotRiskFacts, error) {
	if domain.Environment(req.Environment) == domain.EnvironmentBacktest {
		if r.backtest == nil {
			return SpotRiskFacts{}, unavailableBacktestFacts("Backtest Spot fact reader is unavailable")
		}
		return r.backtest.ReadSpotRiskFacts(ctx, req)
	}
	if r.remote == nil {
		return SpotRiskFacts{}, fmt.Errorf("remote Spot fact reader is unavailable")
	}
	return r.remote.ReadSpotRiskFacts(ctx, req)
}
