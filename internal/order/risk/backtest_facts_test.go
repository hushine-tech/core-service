package risk

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type memorySpotRiskFactStore struct {
	records map[string][]byte
}

func (s *memorySpotRiskFactStore) SaveSpotRiskFact(_ context.Context, record StoredSpotRiskFact) error {
	if s.records == nil {
		s.records = map[string][]byte{}
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	s.records[record.SnapshotID] = raw
	return nil
}

func (s *memorySpotRiskFactStore) LoadSpotRiskFact(_ context.Context, snapshotID string) (StoredSpotRiskFact, error) {
	raw, ok := s.records[snapshotID]
	if !ok {
		return StoredSpotRiskFact{}, ErrSpotRiskFactNotFound
	}
	var record StoredSpotRiskFact
	if err := json.Unmarshal(raw, &record); err != nil {
		return StoredSpotRiskFact{}, err
	}
	return record, nil
}

func TestSpotBacktestFactsAreImmutableSessionOwnedAndReusable(t *testing.T) {
	now := time.Date(2026, 7, 18, 12, 0, 0, 0, time.UTC)
	req, snapshot, facts := validSpotRiskCase()
	req.Environment = int32(domain.EnvironmentBacktest)
	req.SessionID = "session-a"
	req.SpotRiskSnapshotID = "snapshot-a"
	facts.SnapshotID = req.SpotRiskSnapshotID
	facts.CapturedAt = now.Add(-time.Minute)
	store := &memorySpotRiskFactStore{}
	record := StoredSpotRiskFact{
		SnapshotID: req.SpotRiskSnapshotID, SessionID: req.SessionID,
		PortfolioID: req.PortfolioID, VenueID: req.VenueID, UserID: req.UserID,
		Exchange: req.Exchange, Environment: req.Environment, Market: req.Market, Symbol: req.Symbol,
		CapturedAt: facts.CapturedAt, Facts: facts,
	}
	if err := store.SaveSpotRiskFact(context.Background(), record); err != nil {
		t.Fatal(err)
	}

	// Mutating both the original preflight object and a caller-authored payload
	// must not alter the persisted trusted facts.
	facts.Metadata.Filters = nil
	callerFacts := facts
	callerFacts.Metadata.Filters = nil
	req.SpotFacts = &callerFacts
	reader := NewBacktestSpotFactsReader(store, func() time.Time { return now }, 24*time.Hour)
	gate := NewDefaultGate(DefaultGateConfig{
		CapabilityReader: staticCapabilityReader{capability: spotCapability()},
		SnapshotReader:   staticSnapshotReader{snapshot: snapshot},
		SpotFactsReader:  reader,
	})
	decision, err := gate.Review(context.Background(), req)
	if err != nil || decision.Status != DecisionAllow {
		t.Fatalf("first decision=%+v err=%v", decision, err)
	}

	// The same immutable facts remain reusable, while wallet balance is read
	// fresh for each order.
	gate.snapshotReader = staticSnapshotReader{snapshot: Snapshot{Balances: []Balance{{Asset: "USDT", AvailableDecimal: "9.99"}}}}
	decision, err = gate.Review(context.Background(), req)
	if err != nil || decision.ReasonCode != "INSUFFICIENT_QUOTE_BALANCE" {
		t.Fatalf("second decision=%+v err=%v", decision, err)
	}
}

func TestSpotBacktestFactsFailClosed(t *testing.T) {
	now := time.Date(2026, 7, 18, 12, 0, 0, 0, time.UTC)
	req, _, facts := validSpotRiskCase()
	req.Environment = int32(domain.EnvironmentBacktest)
	req.SessionID = "session-a"
	req.SpotRiskSnapshotID = "snapshot-a"
	facts.SnapshotID = req.SpotRiskSnapshotID
	facts.CapturedAt = now.Add(-time.Minute)
	valid := StoredSpotRiskFact{
		SnapshotID: req.SpotRiskSnapshotID, SessionID: req.SessionID,
		PortfolioID: req.PortfolioID, VenueID: req.VenueID, UserID: req.UserID,
		Exchange: req.Exchange, Environment: req.Environment, Market: req.Market, Symbol: req.Symbol,
		CapturedAt: facts.CapturedAt, Facts: facts,
	}
	tests := []struct {
		name   string
		mutate func(*ReviewRequest, *StoredSpotRiskFact)
		seed   bool
	}{
		{name: "missing id", mutate: func(req *ReviewRequest, _ *StoredSpotRiskFact) { req.SpotRiskSnapshotID = "" }},
		{name: "missing record"},
		{name: "other session", seed: true, mutate: func(_ *ReviewRequest, record *StoredSpotRiskFact) { record.SessionID = "session-b" }},
		{name: "other route", seed: true, mutate: func(_ *ReviewRequest, record *StoredSpotRiskFact) { record.VenueID++ }},
		{name: "expired", seed: true, mutate: func(_ *ReviewRequest, record *StoredSpotRiskFact) { record.CapturedAt = now.Add(-25 * time.Hour) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			testReq := req
			record := valid
			if tc.mutate != nil {
				tc.mutate(&testReq, &record)
			}
			store := &memorySpotRiskFactStore{}
			if tc.seed {
				if err := store.SaveSpotRiskFact(context.Background(), record); err != nil {
					t.Fatal(err)
				}
			}
			_, err := NewBacktestSpotFactsReader(store, func() time.Time { return now }, 24*time.Hour).ReadSpotRiskFacts(context.Background(), testReq)
			if !errors.Is(err, ErrSpotBacktestFactsUnavailable) {
				t.Fatalf("error=%v, want %v", err, ErrSpotBacktestFactsUnavailable)
			}
		})
	}
}
