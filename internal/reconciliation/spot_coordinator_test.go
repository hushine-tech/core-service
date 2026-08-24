package reconciliation

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

type spotLifecycleRepairerStub struct {
	calls *[]string
	err   error
}

func (s spotLifecycleRepairerStub) RecoverSpotRoute(context.Context, SpotRepairRequest) ([]domain.SpotRepairIdentity, error) {
	*s.calls = append(*s.calls, "lifecycle")
	if s.err != nil {
		return nil, s.err
	}
	return []domain.SpotRepairIdentity{{
		VenueID: 20, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot,
		Symbol: "BTCUSDT", ExchangeOrderID: "1001", ExchangeTradeID: "9001",
	}}, nil
}

type spotAuthoritativeReaderStub struct {
	calls    *[]string
	snapshot domain.OnlinePortfolioInfo
	err      error
}

func (s spotAuthoritativeReaderStub) ReadSpotAccount(context.Context, SpotRepairRequest) (domain.OnlinePortfolioInfo, error) {
	*s.calls = append(*s.calls, "account")
	return s.snapshot, s.err
}

type spotRepairStoreStub struct {
	calls      *[]string
	local      domain.OnlinePortfolioInfo
	existing   map[string]SpotRepairResult
	commits    []SpotRepairCommit
	failures   []SpotRepairFailure
	applyErr   error
	failureErr error
}

func (s *spotRepairStoreStub) FindSpotRepair(_ context.Context, runID string) (SpotRepairResult, bool, error) {
	if result, ok := s.existing[runID]; ok {
		return result, true, nil
	}
	return SpotRepairResult{}, false, nil
}

func (s *spotRepairStoreStub) ReadSpotRepairLocalState(context.Context, SpotRepairRequest) (domain.OnlinePortfolioInfo, error) {
	*s.calls = append(*s.calls, "local")
	return s.local, nil
}

func (s *spotRepairStoreStub) ApplySpotRepair(_ context.Context, commit SpotRepairCommit) (SpotRepairResult, error) {
	*s.calls = append(*s.calls, "apply")
	s.commits = append(s.commits, commit)
	if s.applyErr != nil {
		return SpotRepairResult{}, s.applyErr
	}
	result := SpotRepairResult{RunID: commit.Request.RunID, RepairSource: commit.Request.RepairSource, RepairStatus: SpotRepairStatusSucceeded, HardPass: true, RepairedIdentities: commit.RepairedIdentities}
	if s.existing == nil {
		s.existing = map[string]SpotRepairResult{}
	}
	s.existing[result.RunID] = result
	return result, nil
}

func (s *spotRepairStoreStub) FailSpotRepair(_ context.Context, failure SpotRepairFailure) error {
	*s.calls = append(*s.calls, "fail")
	s.failures = append(s.failures, failure)
	return s.failureErr
}

func spotRepairRequest() SpotRepairRequest {
	return SpotRepairRequest{
		RunID: "repair-1", PortfolioID: 10, VenueID: 20, UserID: 30, SessionID: "session-1",
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		RepairSource: SpotRepairSourceUserStreamReconnect, TriggeredAt: time.UnixMilli(1700000000000).UTC(),
	}
}

func TestSpotCoordinatorRepairsLifecycleThenRereadsAccountAndPersists(t *testing.T) {
	calls := []string{}
	local := domain.OnlinePortfolioInfo{PortfolioID: 10, Environment: domain.EnvironmentDemo, Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
		{Asset: "BTC", FreeDecimal: "0.9", LockedDecimal: "0"},
	}}}
	authoritative := domain.OnlinePortfolioInfo{PortfolioID: 10, Environment: domain.EnvironmentDemo, Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
		{Asset: "BTC", FreeDecimal: "1.0", LockedDecimal: "0"},
		{Asset: "BNB", FreeDecimal: "0.01", LockedDecimal: "0"},
	}}}
	store := &spotRepairStoreStub{calls: &calls, local: local}
	coordinator := NewSpotCoordinator(
		spotLifecycleRepairerStub{calls: &calls},
		spotAuthoritativeReaderStub{calls: &calls, snapshot: authoritative},
		store,
		testThresholds(),
	)
	result, err := coordinator.Reconcile(context.Background(), spotRepairRequest())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(calls, []string{"lifecycle", "account", "local", "apply"}) {
		t.Fatalf("call order = %v", calls)
	}
	if !result.HardPass || result.RepairStatus != SpotRepairStatusSucceeded || len(result.RepairedIdentities) != 1 {
		t.Fatalf("result = %+v", result)
	}
	if len(store.commits) != 1 || store.commits[0].Authoritative.Spot.Assets[1].Asset != "BNB" || store.commits[0].ObservedDiff.HardPass {
		t.Fatalf("commit = %+v", store.commits)
	}
}

func TestSpotCoordinatorDuplicateRunIsIdempotent(t *testing.T) {
	calls := []string{}
	existing := SpotRepairResult{RunID: "repair-1", RepairStatus: SpotRepairStatusSucceeded, HardPass: true}
	store := &spotRepairStoreStub{calls: &calls, existing: map[string]SpotRepairResult{"repair-1": existing}}
	coordinator := NewSpotCoordinator(
		spotLifecycleRepairerStub{calls: &calls},
		spotAuthoritativeReaderStub{calls: &calls},
		store,
		testThresholds(),
	)
	got, err := coordinator.Reconcile(context.Background(), spotRepairRequest())
	if err != nil {
		t.Fatal(err)
	}
	if got.RunID != existing.RunID || len(calls) != 0 {
		t.Fatalf("duplicate result=%+v calls=%v", got, calls)
	}
}

func TestSpotCoordinatorHardFailureRecordsFailureAndRecoverableCAS(t *testing.T) {
	calls := []string{}
	store := &spotRepairStoreStub{calls: &calls}
	coordinator := NewSpotCoordinator(
		spotLifecycleRepairerStub{calls: &calls, err: errors.New("ambiguous lifecycle")},
		spotAuthoritativeReaderStub{calls: &calls},
		store,
		testThresholds(),
	)
	_, err := coordinator.Reconcile(context.Background(), spotRepairRequest())
	if err == nil {
		t.Fatal("expected lifecycle failure")
	}
	if !reflect.DeepEqual(calls, []string{"lifecycle", "fail"}) || len(store.failures) != 1 {
		t.Fatalf("calls=%v failures=%+v", calls, store.failures)
	}
	if store.failures[0].SessionError != "SPOT_RECONCILIATION_FAILED:repair-1" || store.failures[0].RepairSource != SpotRepairSourceUserStreamReconnect {
		t.Fatalf("failure = %+v", store.failures[0])
	}
}

func TestSpotCoordinatorRejectsNonSpotWithoutMutatingFutures(t *testing.T) {
	calls := []string{}
	store := &spotRepairStoreStub{calls: &calls}
	coordinator := NewSpotCoordinator(spotLifecycleRepairerStub{calls: &calls}, spotAuthoritativeReaderStub{calls: &calls}, store, testThresholds())
	req := spotRepairRequest()
	req.Market = domain.MarketPerpetualFutures
	if _, err := coordinator.Reconcile(context.Background(), req); err == nil {
		t.Fatal("expected non-Spot route rejection")
	}
	if len(calls) != 0 {
		t.Fatalf("Futures route was mutated: %v", calls)
	}
}

func TestSpotCoordinatorRejectsNonCanonicalAuthoritativeWallet(t *testing.T) {
	calls := []string{}
	store := &spotRepairStoreStub{calls: &calls}
	coordinator := NewSpotCoordinator(
		spotLifecycleRepairerStub{calls: &calls},
		spotAuthoritativeReaderStub{calls: &calls, snapshot: domain.OnlinePortfolioInfo{
			PortfolioID: 10,
			Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
				Asset: "btc", FreeDecimal: "1", LockedDecimal: "0",
			}}},
		}},
		store,
		testThresholds(),
	)
	if _, err := coordinator.Reconcile(context.Background(), spotRepairRequest()); err == nil {
		t.Fatal("lowercase authoritative Spot asset passed reconciliation validation")
	}
	if !reflect.DeepEqual(calls, []string{"lifecycle", "account", "fail"}) {
		t.Fatalf("calls = %v, want validation failure before local read/apply", calls)
	}
}
