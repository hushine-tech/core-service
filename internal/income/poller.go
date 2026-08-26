package income

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type ReconciliationCandidateSource interface {
	ListFundingReconciliationCandidates(context.Context, time.Time, time.Duration) ([]ReconciliationCandidate, error)
}

type FundingCredentialProvider interface {
	FundingCredential(context.Context, ReconciliationCandidate) (adapter.ParsedCredential, error)
}

type IncomeConfirmer interface {
	ConfirmIncome(context.Context, ReconciliationRoute, adapter.IncomeRecord) (Entry, ApplyOutcome, error)
}

type PollerConfig struct {
	Overlap         time.Duration
	HealthyInterval time.Duration
	MaxJitter       time.Duration
	HardGrace       time.Duration
	FundingDelay    time.Duration
	SweepInterval   time.Duration
	RequestWeight   int
	PageLimit       int
	Now             func() time.Time
	Jitter          func(time.Duration) time.Duration
	Alert           func(ReconciliationCandidate, error)
}

type pollRouteKey struct {
	sessionID   string
	venueID     int64
	exchange    int16
	environment int16
	market      int16
}

type pollState struct {
	candidate  ReconciliationCandidate
	watermark  time.Time
	nextDue    time.Time
	retryIndex int
	awaiting   bool
	alerted    bool
}

type Poller struct {
	registry    *adapter.Registry
	source      ReconciliationCandidateSource
	credentials FundingCredentialProvider
	confirmer   IncomeConfirmer
	limiter     *WeightedLimiter
	cfg         PollerConfig

	mu        sync.Mutex
	states    map[pollRouteKey]*pollState
	triggered map[adapter.Route]bool
	closed    map[pollRouteKey]bool
}

func NewPoller(registry *adapter.Registry, source ReconciliationCandidateSource, credentials FundingCredentialProvider, confirmer IncomeConfirmer, limiter *WeightedLimiter, cfg PollerConfig) *Poller {
	if cfg.Overlap <= 0 {
		cfg.Overlap = 24 * time.Hour
	}
	if cfg.HealthyInterval <= 0 {
		cfg.HealthyInterval = 15 * time.Minute
	}
	if cfg.MaxJitter <= 0 {
		cfg.MaxJitter = time.Minute
	}
	if cfg.HardGrace <= 0 {
		cfg.HardGrace = 24 * time.Hour
	}
	if cfg.FundingDelay <= 0 {
		cfg.FundingDelay = 10 * time.Second
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = time.Second
	}
	if cfg.RequestWeight <= 0 {
		cfg.RequestWeight = 30
	}
	if cfg.PageLimit <= 0 || cfg.PageLimit > 1000 {
		cfg.PageLimit = 1000
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Jitter == nil {
		cfg.Jitter = func(time.Duration) time.Duration { return 0 }
	}
	if limiter == nil {
		limiter = NewWeightedLimiter(cfg.RequestWeight)
	}
	return &Poller{
		registry: registry, source: source, credentials: credentials, confirmer: confirmer, limiter: limiter, cfg: cfg,
		states: make(map[pollRouteKey]*pollState), triggered: make(map[adapter.Route]bool), closed: make(map[pollRouteKey]bool),
	}
}

func (p *Poller) Trigger(route adapter.Route) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.triggered[route] = true
	for _, state := range p.states {
		if state.candidate.Route == route {
			state.awaiting = true
			state.nextDue = time.Time{}
		}
	}
}

func (p *Poller) NextDue(candidate ReconciliationCandidate) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if state := p.states[pollKey(candidate)]; state != nil {
		return state.nextDue
	}
	return time.Time{}
}

func (p *Poller) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.cfg.SweepInterval)
	defer ticker.Stop()
	for {
		if err := p.Tick(ctx); err != nil && !errors.Is(err, context.Canceled) {
			if p.cfg.Alert != nil {
				p.cfg.Alert(ReconciliationCandidate{}, err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (p *Poller) Tick(ctx context.Context) error {
	if p.source == nil {
		return fmt.Errorf("Funding reconciliation candidate source is required")
	}
	now := p.cfg.Now().UTC()
	candidates, err := p.source.ListFundingReconciliationCandidates(ctx, now, p.cfg.HardGrace)
	if err != nil {
		return err
	}
	desired := make(map[pollRouteKey]struct{}, len(candidates))
	var lastErr error
	for _, candidate := range candidates {
		key := pollKey(candidate)
		desired[key] = struct{}{}
		p.mu.Lock()
		if p.closed[key] {
			p.mu.Unlock()
			continue
		}
		state := p.states[key]
		if state == nil {
			state = &pollState{candidate: candidate, awaiting: p.triggered[candidate.Route]}
			p.states[key] = state
		} else {
			state.candidate = candidate
		}
		delete(p.triggered, candidate.Route)
		if candidate.CompletedAt != nil && !now.Before(candidate.CompletedAt.Add(p.cfg.HardGrace)) && candidate.PendingCount > 0 {
			if !state.alerted && p.cfg.Alert != nil {
				p.cfg.Alert(candidate, fmt.Errorf("Funding reconciliation grace expired with %d unresolved settlements", candidate.PendingCount))
			}
			state.alerted = true
			p.closed[key] = true
			delete(p.states, key)
			p.mu.Unlock()
			continue
		}
		due := state.nextDue.IsZero() || !now.Before(state.nextDue)
		p.mu.Unlock()
		if !due {
			continue
		}
		count, nextFunding, pollErr := p.poll(ctx, candidate, state.watermark, now)
		p.mu.Lock()
		state = p.states[key]
		if state == nil {
			p.mu.Unlock()
			continue
		}
		if pollErr != nil || state.awaiting && count == 0 {
			state.nextDue = now.Add(retryDelay(state.retryIndex))
			state.retryIndex++
			p.mu.Unlock()
			if pollErr != nil {
				lastErr = pollErr
			}
			continue
		}
		state.awaiting = false
		state.retryIndex = 0
		state.watermark = now
		state.nextDue = now.Add(p.cfg.HealthyInterval + boundedPollJitter(p.cfg.Jitter(p.cfg.MaxJitter), p.cfg.MaxJitter))
		if nextFunding != nil {
			fundingDue := nextFunding.Add(p.cfg.FundingDelay)
			if fundingDue.After(now) && fundingDue.Before(state.nextDue) {
				state.nextDue = fundingDue
			}
		}
		if candidate.CompletedAt != nil && candidate.PendingCount == 0 {
			p.closed[key] = true
			delete(p.states, key)
		}
		p.mu.Unlock()
	}
	p.mu.Lock()
	for key := range p.states {
		if _, ok := desired[key]; !ok {
			delete(p.states, key)
		}
	}
	p.mu.Unlock()
	return lastErr
}

func (p *Poller) PollNow(ctx context.Context, candidate ReconciliationCandidate) error {
	_, _, err := p.poll(ctx, candidate, time.Time{}, p.cfg.Now().UTC())
	return err
}

func (p *Poller) poll(ctx context.Context, candidate ReconciliationCandidate, watermark, end time.Time) (int, *time.Time, error) {
	if p.registry == nil || p.credentials == nil || p.confirmer == nil {
		return 0, nil, fmt.Errorf("Funding poller dependencies are required")
	}
	credential, err := p.credentials.FundingCredential(ctx, candidate)
	if err != nil {
		return 0, nil, err
	}
	reader, err := p.registry.IncomeHistoryReader(candidate.Route)
	if err != nil {
		return 0, nil, err
	}
	start := watermark
	if start.IsZero() {
		start = end
	}
	start = start.Add(-p.cfg.Overlap)
	count := 0
	var nextFunding *time.Time
	for pageNumber := 1; ; pageNumber++ {
		if err := p.limiter.Acquire(ctx, p.cfg.RequestWeight); err != nil {
			return count, nextFunding, err
		}
		page, callErr := reader.ListIncome(ctx, adapter.IncomeHistoryRequest{
			Route: candidate.Route, Credential: credential, IncomeType: fundingFeeIncomeType,
			StartTime: start, EndTime: end, Page: pageNumber, Limit: p.cfg.PageLimit,
		})
		p.limiter.Release(p.cfg.RequestWeight)
		if callErr != nil {
			return count, nextFunding, callErr
		}
		for _, record := range page.Records {
			if _, _, err := p.confirmer.ConfirmIncome(ctx, ReconciliationRoute{Route: candidate.Route, Credential: credential}, record); err != nil {
				return count, nextFunding, err
			}
			count++
			if factReader, factErr := p.registry.FundingFactReader(candidate.Route); factErr == nil {
				fact, factErr := factReader.ReadFundingFact(ctx, adapter.FundingFactRequest{Route: candidate.Route, Symbol: record.Symbol, FundingTime: record.OccurredAt})
				if factErr == nil && fact.NextFundingTime != nil && (nextFunding == nil || fact.NextFundingTime.Before(*nextFunding)) {
					next := *fact.NextFundingTime
					nextFunding = &next
				}
			}
		}
		if !page.HasMore {
			break
		}
	}
	return count, nextFunding, nil
}

func pollKey(candidate ReconciliationCandidate) pollRouteKey {
	return pollRouteKey{
		sessionID: candidate.SessionID, venueID: candidate.Route.VenueID,
		exchange: int16(candidate.Route.Exchange), environment: int16(candidate.Route.Environment), market: int16(candidate.Route.Market),
	}
}

func retryDelay(index int) time.Duration {
	delays := [...]time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}
	if index < 0 {
		index = 0
	}
	if index >= len(delays) {
		return delays[len(delays)-1]
	}
	return delays[index]
}

func boundedPollJitter(value, maximum time.Duration) time.Duration {
	if value < 0 {
		return 0
	}
	if value > maximum {
		return maximum
	}
	return value
}

type WeightedLimiter struct {
	capacity int
	tokens   chan struct{}
}

func NewWeightedLimiter(capacity int) *WeightedLimiter {
	if capacity <= 0 {
		capacity = 30
	}
	return &WeightedLimiter{capacity: capacity, tokens: make(chan struct{}, capacity)}
}

func (l *WeightedLimiter) Acquire(ctx context.Context, weight int) error {
	if l == nil || weight <= 0 || weight > l.capacity {
		return fmt.Errorf("invalid limiter weight")
	}
	acquired := 0
	for acquired < weight {
		select {
		case l.tokens <- struct{}{}:
			acquired++
		case <-ctx.Done():
			l.Release(acquired)
			return ctx.Err()
		}
	}
	return nil
}

func (l *WeightedLimiter) Release(weight int) {
	if l == nil {
		return
	}
	for i := 0; i < weight; i++ {
		<-l.tokens
	}
}
