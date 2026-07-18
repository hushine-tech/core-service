package binance

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type spotMetadataSource interface {
	ReadSpotSymbolRulesSnapshot(context.Context, adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error)
}

type spotMetadataCacheKey struct {
	Endpoint    string
	Environment domain.Environment
	Symbol      string
}

type spotMetadataCacheEntry struct {
	rule           adapter.SpotSymbolRule
	accountFilters adapter.AccountFilterSnapshot
	readAt         time.Time
	batchID        uint64
}

type spotMetadataFlight struct {
	done     chan struct{}
	snapshot adapter.SpotSymbolRulesSnapshot
	err      error
}

type spotMetadataCache struct {
	source spotMetadataSource
	now    func() time.Time
	ttl    time.Duration

	mu          sync.Mutex
	entries     map[spotMetadataCacheKey]spotMetadataCacheEntry
	flights     map[string]*spotMetadataFlight
	nextBatchID uint64
}

func newSpotMetadataCache(source spotMetadataSource, now func() time.Time, ttl time.Duration) *spotMetadataCache {
	if now == nil {
		now = time.Now
	}
	if ttl <= 0 {
		ttl = spotMetadataTTL
	}
	return &spotMetadataCache{
		source:  source,
		now:     now,
		ttl:     ttl,
		entries: make(map[spotMetadataCacheKey]spotMetadataCacheEntry),
		flights: make(map[string]*spotMetadataFlight),
	}
}

func (c *spotMetadataCache) ReadSpotSymbolRulesSnapshot(ctx context.Context, req adapter.SpotSymbolRulesSnapshotRequest) (adapter.SpotSymbolRulesSnapshot, error) {
	if c == nil || c.source == nil {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("Spot metadata source is not configured")
	}
	symbols, err := normalizeSpotMetadataSymbols(req.Symbols)
	if err != nil {
		return adapter.SpotSymbolRulesSnapshot{}, err
	}
	req.Symbols = symbols
	req.Endpoint = strings.TrimSpace(req.Endpoint)
	if req.Endpoint == "" {
		return adapter.SpotSymbolRulesSnapshot{}, fmt.Errorf("Spot metadata endpoint is required")
	}
	now := c.now().UTC()

	c.mu.Lock()
	if snapshot, ok := c.readCachedLocked(req, now); ok {
		c.mu.Unlock()
		return cloneSpotRulesSnapshot(snapshot), nil
	}
	flightKey := spotMetadataFlightKey(req)
	if flight := c.flights[flightKey]; flight != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return adapter.SpotSymbolRulesSnapshot{}, ctx.Err()
		case <-flight.done:
			return cloneSpotRulesSnapshot(flight.snapshot), flight.err
		}
	}
	flight := &spotMetadataFlight{done: make(chan struct{})}
	c.flights[flightKey] = flight
	c.mu.Unlock()

	snapshot, readErr := c.source.ReadSpotSymbolRulesSnapshot(ctx, req)
	if readErr == nil {
		readErr = validateSpotMetadataSnapshotIdentity(snapshot, req)
	}
	if readErr == nil {
		snapshot = cloneSpotRulesSnapshot(snapshot)
		if snapshot.ReadAt.IsZero() {
			snapshot.ReadAt = now
		}
	}

	c.mu.Lock()
	if readErr == nil {
		c.nextBatchID++
		for _, symbol := range symbols {
			key := spotMetadataCacheKey{Endpoint: req.Endpoint, Environment: req.Environment, Symbol: symbol}
			c.entries[key] = spotMetadataCacheEntry{
				rule:           cloneSpotSymbolRule(snapshot.RulesBySymbol[symbol]),
				accountFilters: cloneAccountFilterSnapshot(snapshot.AccountFilters),
				readAt:         snapshot.ReadAt,
				batchID:        c.nextBatchID,
			}
		}
	}
	flight.snapshot = cloneSpotRulesSnapshot(snapshot)
	flight.err = readErr
	delete(c.flights, flightKey)
	close(flight.done)
	c.mu.Unlock()
	return cloneSpotRulesSnapshot(snapshot), readErr
}

func (c *spotMetadataCache) readCachedLocked(req adapter.SpotSymbolRulesSnapshotRequest, now time.Time) (adapter.SpotSymbolRulesSnapshot, bool) {
	var batchID uint64
	var readAt time.Time
	var filters adapter.AccountFilterSnapshot
	rules := make(map[string]adapter.SpotSymbolRule, len(req.Symbols))
	for _, symbol := range req.Symbols {
		entry, ok := c.entries[spotMetadataCacheKey{Endpoint: req.Endpoint, Environment: req.Environment, Symbol: symbol}]
		if !ok {
			return adapter.SpotSymbolRulesSnapshot{}, false
		}
		age := now.Sub(entry.readAt)
		if age < 0 || age >= c.ttl {
			return adapter.SpotSymbolRulesSnapshot{}, false
		}
		if batchID == 0 {
			batchID = entry.batchID
			readAt = entry.readAt
			filters = cloneAccountFilterSnapshot(entry.accountFilters)
		} else if entry.batchID != batchID {
			return adapter.SpotSymbolRulesSnapshot{}, false
		}
		rules[symbol] = cloneSpotSymbolRule(entry.rule)
	}
	return adapter.SpotSymbolRulesSnapshot{
		RulesBySymbol:  rules,
		AccountFilters: filters,
		ReadAt:         readAt,
		Endpoint:       req.Endpoint,
		Environment:    req.Environment,
	}, true
}

func validateSpotMetadataSnapshotIdentity(snapshot adapter.SpotSymbolRulesSnapshot, req adapter.SpotSymbolRulesSnapshotRequest) error {
	if strings.TrimSpace(snapshot.Endpoint) != req.Endpoint {
		return fmt.Errorf("Spot metadata endpoint mismatch")
	}
	if snapshot.Environment != req.Environment {
		return fmt.Errorf("Spot metadata environment mismatch")
	}
	for _, symbol := range req.Symbols {
		rule, ok := snapshot.RulesBySymbol[symbol]
		if !ok || strings.ToUpper(strings.TrimSpace(rule.Symbol)) != symbol {
			return fmt.Errorf("Spot metadata snapshot missing symbol %s", symbol)
		}
	}
	return nil
}

func spotMetadataFlightKey(req adapter.SpotSymbolRulesSnapshotRequest) string {
	symbols := append([]string(nil), req.Symbols...)
	sort.Strings(symbols)
	return fmt.Sprintf("%s\x00%d\x00%s", req.Endpoint, req.Environment, strings.Join(symbols, "\x00"))
}

func cloneSpotRulesSnapshot(in adapter.SpotSymbolRulesSnapshot) adapter.SpotSymbolRulesSnapshot {
	out := in
	out.RulesBySymbol = make(map[string]adapter.SpotSymbolRule, len(in.RulesBySymbol))
	for symbol, rule := range in.RulesBySymbol {
		out.RulesBySymbol[symbol] = cloneSpotSymbolRule(rule)
	}
	out.AccountFilters = cloneAccountFilterSnapshot(in.AccountFilters)
	return out
}

func cloneSpotSymbolRule(in adapter.SpotSymbolRule) adapter.SpotSymbolRule {
	out := in
	out.OrderTypes = append([]string(nil), in.OrderTypes...)
	out.Filters = append([]adapter.SymbolFilter(nil), in.Filters...)
	out.PermissionSets = make([][]string, len(in.PermissionSets))
	for i := range in.PermissionSets {
		out.PermissionSets[i] = append([]string(nil), in.PermissionSets[i]...)
	}
	return out
}

func cloneAccountFilterSnapshot(in adapter.AccountFilterSnapshot) adapter.AccountFilterSnapshot {
	return adapter.AccountFilterSnapshot{
		ExchangeFilters: append([]adapter.SymbolFilter(nil), in.ExchangeFilters...),
		SymbolFilters:   append([]adapter.SymbolFilter(nil), in.SymbolFilters...),
		AssetFilters:    append([]adapter.AssetFilter(nil), in.AssetFilters...),
	}
}
