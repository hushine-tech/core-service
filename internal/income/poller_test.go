package income

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

type pollerSource struct {
	routes []ReconciliationCandidate
}

func (s *pollerSource) ListFundingReconciliationCandidates(context.Context, time.Time, time.Duration) ([]ReconciliationCandidate, error) {
	return append([]ReconciliationCandidate(nil), s.routes...), nil
}

type pollerCredentials struct{}

func (pollerCredentials) FundingCredential(context.Context, ReconciliationCandidate) (adapter.ParsedCredential, error) {
	return adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}}, nil
}

type pollerIncomeReader struct {
	mu        sync.Mutex
	pages     []adapter.IncomeHistoryPage
	requests  []adapter.IncomeHistoryRequest
	active    int
	maxActive int
	entered   chan struct{}
	release   chan struct{}
}

func (r *pollerIncomeReader) ListIncome(_ context.Context, request adapter.IncomeHistoryRequest) (adapter.IncomeHistoryPage, error) {
	r.mu.Lock()
	r.requests = append(r.requests, request)
	r.active++
	if r.active > r.maxActive {
		r.maxActive = r.active
	}
	index := len(r.requests) - 1
	r.mu.Unlock()
	if r.entered != nil {
		r.entered <- struct{}{}
		<-r.release
	}
	r.mu.Lock()
	r.active--
	defer r.mu.Unlock()
	if index < len(r.pages) {
		return r.pages[index], nil
	}
	return adapter.IncomeHistoryPage{Page: request.Page}, nil
}

type pollerFactory struct {
	coordinatorFactory
	income adapter.IncomeHistoryReader
}

func (f pollerFactory) IncomeHistoryReader() (adapter.IncomeHistoryReader, error) {
	return f.income, nil
}

type pollerConfirmer struct {
	records []adapter.IncomeRecord
}

func (c *pollerConfirmer) ConfirmIncome(_ context.Context, _ ReconciliationRoute, record adapter.IncomeRecord) (Entry, ApplyOutcome, error) {
	c.records = append(c.records, record)
	return Entry{}, ApplyOutcome{Applied: true}, nil
}

func TestIncomePollStartupUsesImmediate24HourOverlapAndPagesToEnd(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	route := pollCandidate(31, now)
	firstPage := make([]adapter.IncomeRecord, 1000)
	for index := range firstPage {
		firstPage[index] = adapter.IncomeRecord{
			ExternalTransactionID: "page-one", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT",
			SignedAmountDecimal: "0", OccurredAt: now.Add(-time.Minute),
		}
	}
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{
		{Page: 1, HasMore: true, Records: firstPage},
		{Page: 2, HasMore: false, Records: []adapter.IncomeRecord{{ExternalTransactionID: "final", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-0.1", OccurredAt: now.Add(-time.Minute)}}},
	}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{income: reader})
	confirmer := &pollerConfirmer{}
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, confirmer, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.requests) != 2 || reader.requests[0].Page != 1 || reader.requests[1].Page != 2 {
		t.Fatalf("requests = %+v", reader.requests)
	}
	for _, request := range reader.requests {
		if !request.StartTime.Equal(now.Add(-24*time.Hour)) || !request.EndTime.Equal(now) || request.Limit != 1000 {
			t.Fatalf("overlap request = %+v", request)
		}
	}
	if len(confirmer.records) != 1001 || confirmer.records[1000].ExternalTransactionID != "final" {
		t.Fatalf("confirmed record count/final = %d/%q", len(confirmer.records), confirmer.records[len(confirmer.records)-1].ExternalTransactionID)
	}
}

func TestIncomePollRetryScheduleIsDeterministicAndCapsAtFiveMinutes(t *testing.T) {
	now := time.Unix(2000, 0).UTC()
	route := pollCandidate(32, now)
	reader := &pollerIncomeReader{}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	poller.Trigger(route.Route)
	wants := []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 5 * time.Minute}
	for index, want := range wants {
		if err := poller.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := poller.NextDue(route); !got.Equal(now.Add(want)) {
			t.Fatalf("retry %d due = %s, want %s", index, got, now.Add(want))
		}
		now = now.Add(want)
	}
}

func TestIncomePollUsesNextFundingTimeAndHealthyPeriodicJitter(t *testing.T) {
	now := time.Unix(3000, 0).UTC()
	firstPollAt := now
	route := pollCandidate(33, now)
	nextFunding := now.Add(5 * time.Minute)
	factReader := &coordinatorFactReader{fact: adapter.FundingFact{
		Symbol: "BTCUSDT", FundingTime: now.Add(-time.Minute), FundingRateDecimal: "0.1", MarkPriceDecimal: "100", SettlementAsset: "USDT", NextFundingTime: &nextFunding,
	}}
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{{Records: []adapter.IncomeRecord{{ExternalTransactionID: "one", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-1", OccurredAt: now.Add(-time.Minute)}}}}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{coordinatorFactory: coordinatorFactory{facts: factReader}, income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{
		Now: func() time.Time { return now }, Jitter: func(time.Duration) time.Duration { return 45 * time.Second },
	})
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := poller.NextDue(route); !got.Equal(nextFunding.Add(10 * time.Second)) {
		t.Fatalf("next Funding due = %s", got)
	}

	// With no nearer Funding fact, healthy repair is 15m plus bounded jitter.
	factReader.fact.NextFundingTime = nil
	now = nextFunding.Add(10 * time.Second)
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := poller.NextDue(route); !got.Equal(now.Add(15*time.Minute + 45*time.Second)) {
		t.Fatalf("healthy due = %s", got)
	}
	if len(reader.requests) != 2 || !reader.requests[1].StartTime.Equal(firstPollAt.Add(-24*time.Hour)) || !reader.requests[1].EndTime.Equal(now) {
		t.Fatalf("successful watermark overlap requests = %+v", reader.requests)
	}
}

func TestIncomePollGlobalLimiterSerializesWeightThirtyCalls(t *testing.T) {
	now := time.Unix(4000, 0).UTC()
	routeA := pollCandidate(34, now)
	routeB := pollCandidate(35, now)
	reader := &pollerIncomeReader{entered: make(chan struct{}, 2), release: make(chan struct{}, 2)}
	registry := adapter.NewRegistry()
	registry.Register(routeA.Route.Implementation(), pollerFactory{income: reader})
	limiter := NewWeightedLimiter(30)
	poller := NewPoller(registry, &pollerSource{}, pollerCredentials{}, &pollerConfirmer{}, limiter, PollerConfig{Now: func() time.Time { return now }})

	done := make(chan error, 2)
	go func() { done <- poller.PollNow(context.Background(), routeA) }()
	<-reader.entered
	go func() { done <- poller.PollNow(context.Background(), routeB) }()
	select {
	case <-reader.entered:
		t.Fatal("second weight-30 request entered before first released")
	case <-time.After(50 * time.Millisecond):
	}
	reader.release <- struct{}{}
	<-reader.entered
	reader.release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.maxActive != 1 {
		t.Fatalf("max active requests = %d", reader.maxActive)
	}
}

func TestIncomePollGraceClosesAfterFinalOverlapAndHardCapAlertsUnresolved(t *testing.T) {
	now := time.Unix(5000, 0).UTC()
	completed := now.Add(-time.Hour)
	closed := pollCandidate(36, now)
	closed.CompletedAt = &completed
	closed.PendingCount = 0
	reader := &pollerIncomeReader{}
	source := &pollerSource{routes: []ReconciliationCandidate{closed}}
	registry := adapter.NewRegistry()
	registry.Register(closed.Route.Implementation(), pollerFactory{income: reader})
	alerts := 0
	poller := NewPoller(registry, source, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }, Alert: func(ReconciliationCandidate, error) { alerts++ }})
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(20 * time.Minute)
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.requests) != 1 {
		t.Fatalf("closed grace queries = %d, want one final overlap", len(reader.requests))
	}

	unresolved := pollCandidate(37, now)
	hardCompleted := now.Add(-24 * time.Hour)
	unresolved.CompletedAt = &hardCompleted
	unresolved.PendingCount = 1
	source.routes = []ReconciliationCandidate{unresolved}
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if alerts != 1 || len(reader.requests) != 1 {
		t.Fatalf("alerts=%d queries=%d", alerts, len(reader.requests))
	}
}

func TestIncomePollRouteFailureDoesNotStarveIndependentReconciliation(t *testing.T) {
	now := time.Unix(6000, 0).UTC()
	failing := pollCandidate(38, now)
	failing.Route.Exchange = domain.Exchange(87)
	healthy := pollCandidate(39, now)
	healthy.Route.Exchange = domain.Exchange(88)
	reader := &pollerIncomeReader{}
	registry := adapter.NewRegistry()
	registry.Register(healthy.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{failing, healthy}}, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	if err := poller.Tick(context.Background()); err == nil {
		t.Fatal("unsupported route error was not reported")
	}
	if len(reader.requests) != 1 || reader.requests[0].Route != healthy.Route {
		t.Fatalf("healthy route requests = %+v", reader.requests)
	}
	if got := poller.NextDue(failing); !got.Equal(now.Add(10 * time.Second)) {
		t.Fatalf("failing route retry due = %s", got)
	}
}

func pollCandidate(venueID int64, now time.Time) ReconciliationCandidate {
	return ReconciliationCandidate{
		SessionID: "session", PortfolioID: 10, UserID: 20,
		Route:     adapter.Route{VenueID: venueID, Exchange: domain.Exchange(88), Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
		StartedAt: now.Add(-time.Hour),
	}
}
