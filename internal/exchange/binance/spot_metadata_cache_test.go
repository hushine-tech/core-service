package binance

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type fakeMetadataClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeMetadataClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeMetadataClock) Advance(delta time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(delta)
	c.mu.Unlock()
}

type scriptedSpotMetadataSource struct {
	mu        sync.Mutex
	calls     int
	responses []spotMetadataSourceResult
	block     chan struct{}
}

type spotMetadataSourceResult struct {
	snapshot adapter.SpotSymbolRulesSnapshot
	err      error
}

type fixedIdentitySpotMetadataSource struct {
	snapshot adapter.SpotSymbolRulesSnapshot
}

func (s fixedIdentitySpotMetadataSource) ReadSpotSymbolRulesSnapshot(context.Context, adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	return cloneSpotRulesSnapshot(s.snapshot), nil
}

func (s *scriptedSpotMetadataSource) ReadSpotSymbolRulesSnapshot(_ context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	s.mu.Lock()
	s.calls++
	index := s.calls - 1
	result := s.responses[len(s.responses)-1]
	if index < len(s.responses) {
		result = s.responses[index]
	}
	block := s.block
	s.mu.Unlock()
	if block != nil {
		<-block
	}
	snapshot := cloneSpotRulesSnapshot(result.snapshot)
	snapshot.Endpoint = req.Endpoint
	snapshot.Environment = req.Environment
	if snapshot.RulesBySymbol == nil {
		snapshot.RulesBySymbol = make(map[string]adapter.SpotSymbolRule)
	}
	for _, symbol := range req.Symbols {
		if _, ok := snapshot.RulesBySymbol[symbol]; !ok {
			snapshot.RulesBySymbol[symbol] = adapter.SpotSymbolRule{Symbol: symbol, QuoteAsset: "USDT", Status: "TRADING", SpotTradingAllowed: true, PermissionSets: [][]string{{"SPOT"}}}
		}
	}
	return snapshot, result.err
}

func (s *scriptedSpotMetadataSource) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *scriptedSpotMetadataSource) SetBlock(block chan struct{}) {
	s.mu.Lock()
	s.block = block
	s.mu.Unlock()
}

func TestSpotMetadataCacheUsesStrictFiveMinuteBoundaryAndNoExpiredFallback(t *testing.T) {
	clock := &fakeMetadataClock{now: time.Unix(100, 0).UTC()}
	initial := cachedSpotSnapshot(clock.Now(), "endpoint-a", domain.EnvironmentDemo, "BTCUSDT")
	rule := initial.RulesBySymbol["BTCUSDT"]
	rule.Filters = []adapter.SymbolFilter{{FilterType: "LOT_SIZE", MinQty: "0.00001000"}}
	initial.RulesBySymbol["BTCUSDT"] = rule
	initial.AccountFilters.AssetFilters = []adapter.AssetFilter{{FilterType: "MAX_ASSET", Asset: "BTC", Limit: "100"}}
	source := &scriptedSpotMetadataSource{responses: []spotMetadataSourceResult{
		{snapshot: initial},
		{err: errors.New("exchange unavailable")},
	}}
	cache := newSpotMetadataCache(source, clock.Now, 5*time.Minute)
	req := adapter.SpotSymbolRulesSnapshotRequest{Environment: domain.EnvironmentDemo, Endpoint: "endpoint-a", Symbols: []string{"BTCUSDT"}}

	first, err := cache.ReadSpotSymbolRulesSnapshot(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	mutated := first.RulesBySymbol["BTCUSDT"]
	mutated.PermissionSets[0][0] = "MUTATED"
	mutated.Filters[0].MinQty = "999"
	first.RulesBySymbol["BTCUSDT"] = mutated
	first.AccountFilters.AssetFilters[0].Asset = "MUTATED"
	clock.Advance(5*time.Minute - time.Nanosecond)
	second, err := cache.ReadSpotSymbolRulesSnapshot(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	secondRule := second.RulesBySymbol["BTCUSDT"]
	if source.Calls() != 1 || secondRule.Symbol != "BTCUSDT" || secondRule.PermissionSets[0][0] != "SPOT" || secondRule.Filters[0].MinQty != "0.00001000" || second.AccountFilters.AssetFilters[0].Asset != "BTC" {
		t.Fatalf("cache hit calls=%d snapshot=%#v", source.Calls(), second)
	}
	clock.Advance(time.Nanosecond)
	if _, err := cache.ReadSpotSymbolRulesSnapshot(context.Background(), req); err == nil {
		t.Fatal("exactly five minutes must refresh and return refresh failure")
	}
	if source.Calls() != 2 {
		t.Fatalf("source calls = %d, want 2", source.Calls())
	}
}

func TestSpotMetadataCacheIsolatesEndpointEnvironmentSymbolAndSingleflights(t *testing.T) {
	clock := &fakeMetadataClock{now: time.Unix(100, 0).UTC()}
	block := make(chan struct{})
	source := &scriptedSpotMetadataSource{
		responses: []spotMetadataSourceResult{{snapshot: cachedSpotSnapshot(clock.Now(), "endpoint-a", domain.EnvironmentDemo, "BTCUSDT")}},
		block:     block,
	}
	cache := newSpotMetadataCache(source, clock.Now, 5*time.Minute)
	req := adapter.SpotSymbolRulesSnapshotRequest{Environment: domain.EnvironmentDemo, Endpoint: "endpoint-a", Symbols: []string{"BTCUSDT"}}

	const readers = 12
	errs := make(chan error, readers)
	for range readers {
		go func() {
			_, err := cache.ReadSpotSymbolRulesSnapshot(context.Background(), req)
			errs <- err
		}()
	}
	deadline := time.Now().Add(time.Second)
	for source.Calls() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(block)
	for range readers {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if source.Calls() != 1 {
		t.Fatalf("concurrent source calls = %d, want 1", source.Calls())
	}

	source.SetBlock(nil)
	for _, isolated := range []adapter.SpotSymbolRulesSnapshotRequest{
		{Environment: domain.EnvironmentLive, Endpoint: "endpoint-a", Symbols: []string{"BTCUSDT"}},
		{Environment: domain.EnvironmentDemo, Endpoint: "endpoint-b", Symbols: []string{"BTCUSDT"}},
		{Environment: domain.EnvironmentDemo, Endpoint: "endpoint-a", Symbols: []string{"ETHUSDT"}},
	} {
		if _, err := cache.ReadSpotSymbolRulesSnapshot(context.Background(), isolated); err != nil {
			t.Fatal(err)
		}
	}
	if source.Calls() != 4 {
		t.Fatalf("isolated source calls = %d, want 4", source.Calls())
	}
}

func TestSpotMetadataCacheRejectsBacktestIdentityOnDemoRoute(t *testing.T) {
	clock := &fakeMetadataClock{now: time.Unix(100, 0).UTC()}
	snapshot := cachedSpotSnapshot(clock.Now(), "endpoint-a", domain.EnvironmentBacktest, "BTCUSDT")
	cache := newSpotMetadataCache(fixedIdentitySpotMetadataSource{snapshot: snapshot}, clock.Now, 5*time.Minute)
	_, err := cache.ReadSpotSymbolRulesSnapshot(context.Background(), adapter.SpotSymbolRulesSnapshotRequest{
		Environment: domain.EnvironmentDemo,
		Endpoint:    "endpoint-a",
		Symbols:     []string{"BTCUSDT"},
	})
	if err == nil {
		t.Fatal("Backtest environment identity must not be treated as unset on a Demo route")
	}
}

func cachedSpotSnapshot(readAt time.Time, endpoint string, environment domain.Environment, symbols ...string) adapter.SpotSymbolRulesSnapshot {
	rules := make(map[string]adapter.SpotSymbolRule, len(symbols))
	for _, symbol := range symbols {
		rules[symbol] = adapter.SpotSymbolRule{Symbol: symbol, QuoteAsset: "USDT", Status: "TRADING", SpotTradingAllowed: true, PermissionSets: [][]string{{"SPOT"}}}
	}
	return adapter.SpotSymbolRulesSnapshot{RulesBySymbol: rules, ReadAt: readAt, Endpoint: endpoint, Environment: environment}
}
