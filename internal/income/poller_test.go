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
	errors    []error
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
		if index < len(r.errors) && r.errors[index] != nil {
			return adapter.IncomeHistoryPage{}, r.errors[index]
		}
		return r.pages[index], nil
	}
	if index < len(r.errors) && r.errors[index] != nil {
		return adapter.IncomeHistoryPage{}, r.errors[index]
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
	records       []adapter.IncomeRecord
	confirmations []IncomeConfirmation
	errors        []error
}

func (c *pollerConfirmer) ConfirmIncomeForReconciliation(_ context.Context, _ ReconciliationRoute, record adapter.IncomeRecord) (IncomeConfirmation, error) {
	c.records = append(c.records, record)
	index := len(c.records) - 1
	if index < len(c.errors) && c.errors[index] != nil {
		return IncomeConfirmation{}, c.errors[index]
	}
	if index < len(c.confirmations) {
		return c.confirmations[index], nil
	}
	return IncomeConfirmation{Outcome: ApplyOutcome{Applied: true}}, nil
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

	poller.TriggerSettlement(route.Route, route.SessionID, "funding:pending")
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

func TestIncomePollSettlementTriggerTargetsExactSessionOnSharedRoute(t *testing.T) {
	now := time.Unix(2050, 0).UTC()
	first := pollCandidate(319, now)
	first.SessionID = "first"
	second := first
	second.SessionID = "second"
	reader := &pollerIncomeReader{}
	registry := adapter.NewRegistry()
	registry.Register(first.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{first, second}}, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	poller.TriggerSettlement(first.Route, first.SessionID, "first-pending")
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := poller.NextDue(first); !got.Equal(now.Add(10 * time.Second)) {
		t.Fatalf("target Session retry due = %s", got)
	}
	if got := poller.NextDue(second); !got.Equal(now.Add(15 * time.Minute)) {
		t.Fatalf("unrelated Session next due = %s", got)
	}
}

func TestIncomePollUnrelatedOverlapDoesNotConfirmSpecificPendingSettlement(t *testing.T) {
	now := time.Unix(2100, 0).UTC()
	route := pollCandidate(320, now)
	route.PendingSettlementKeys = []string{"funding:wanted"}
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{{Records: []adapter.IncomeRecord{{
		ExternalTransactionID: "other", IncomeType: "FUNDING_FEE", Symbol: "ETHUSDT", Asset: "USDT",
		SignedAmountDecimal: "-1", OccurredAt: now.Add(-time.Hour),
	}}}}}
	confirmer := &pollerConfirmer{confirmations: []IncomeConfirmation{{Entry: Entry{SettlementKey: "funding:other"}}}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, confirmer, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := poller.NextDue(route); !got.Equal(now.Add(10 * time.Second)) {
		t.Fatalf("unmatched pending retry due = %s", got)
	}
}

func TestIncomePollMatchedPendingSettlementReturnsToHealthySchedule(t *testing.T) {
	now := time.Unix(2200, 0).UTC()
	route := pollCandidate(321, now)
	route.PendingSettlementKeys = []string{"funding:wanted"}
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{{Records: []adapter.IncomeRecord{{
		ExternalTransactionID: "wanted", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT",
		SignedAmountDecimal: "-1", OccurredAt: now.Add(-time.Hour),
	}}}}}
	confirmer := &pollerConfirmer{confirmations: []IncomeConfirmation{{Entry: Entry{SettlementKey: "funding:wanted"}}}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, confirmer, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := poller.NextDue(route); !got.Equal(now.Add(15 * time.Minute)) {
		t.Fatalf("matched pending next due = %s", got)
	}
}

func TestIncomePollSeparatesRetryableTerminalAndPendingNotFound(t *testing.T) {
	now := time.Unix(2300, 0).UTC()
	retryable := pollCandidate(322, now)
	retryable.Route.Exchange = domain.Exchange(89)
	terminal := pollCandidate(323, now)
	terminal.Route.Exchange = domain.Exchange(90)
	pending := pollCandidate(324, now)
	pending.Route.Exchange = domain.Exchange(91)
	pending.PendingSettlementKeys = []string{"missing"}
	registry := adapter.NewRegistry()
	retryErr := adapter.Error{Code: "temporary", Retryable: true}
	registry.Register(retryable.Route.Implementation(), pollerFactory{income: &pollerIncomeReader{errors: []error{retryErr, retryErr}}})
	registry.Register(terminal.Route.Implementation(), pollerFactory{income: &pollerIncomeReader{errors: []error{adapter.Error{Code: "invalid_auth", Retryable: false}}}})
	registry.Register(pending.Route.Implementation(), pollerFactory{income: &pollerIncomeReader{}})
	alerts := make([]ReconciliationCandidate, 0)
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{retryable, terminal, pending}}, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{
		Now: func() time.Time { return now }, Alert: func(candidate ReconciliationCandidate, _ error) { alerts = append(alerts, candidate) },
	})

	if err := poller.Tick(context.Background()); err == nil {
		t.Fatal("retryable adapter failure was not reported")
	}
	if got := poller.NextDue(retryable); !got.Equal(now.Add(10 * time.Second)) {
		t.Fatalf("retryable next due = %s", got)
	}
	if got := poller.NextDue(pending); !got.Equal(now.Add(10 * time.Second)) {
		t.Fatalf("pending-not-found next due = %s", got)
	}
	if got := poller.NextDue(terminal); !got.IsZero() {
		t.Fatalf("terminal failure remained scheduled at %s", got)
	}
	if len(alerts) != 1 || alerts[0].Route != terminal.Route {
		t.Fatalf("terminal alerts = %+v", alerts)
	}
	now = now.Add(10 * time.Second)
	if err := poller.Tick(context.Background()); err == nil {
		t.Fatal("retryable failure did not retry")
	}
	if len(alerts) != 1 {
		t.Fatalf("terminal failure alerted repeatedly: %+v", alerts)
	}
	if got := poller.NextDue(terminal); !got.IsZero() {
		t.Fatalf("terminal failure restarted at %s", got)
	}
}

func TestIncomePollOfflineRowIsSkippedAndLaterRowIsConfirmed(t *testing.T) {
	now := time.Unix(2400, 0).UTC()
	route := pollCandidate(325, now)
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{{Records: []adapter.IncomeRecord{
		{ExternalTransactionID: "offline", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-1", OccurredAt: now.Add(-2 * time.Hour)},
		{ExternalTransactionID: "valid", IncomeType: "FUNDING_FEE", Symbol: "ETHUSDT", Asset: "USDT", SignedAmountDecimal: "-2", OccurredAt: now.Add(-time.Hour)},
	}}}}
	confirmer := &pollerConfirmer{errors: []error{ErrOffline, nil}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{}, pollerCredentials{}, confirmer, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	if err := poller.PollNow(context.Background(), route); err != nil {
		t.Fatalf("PollNow: %v", err)
	}
	if len(confirmer.records) != 2 || confirmer.records[1].ExternalTransactionID != "valid" {
		t.Fatalf("confirmed records = %+v", confirmer.records)
	}
}

func TestIncomePollUsesConfirmationSchedulingMetadataWithoutDuplicateFactLookup(t *testing.T) {
	now := time.Unix(2500, 0).UTC()
	route := pollCandidate(326, now)
	nextFunding := now.Add(5 * time.Minute)
	facts := &coordinatorFactReader{fact: adapter.FundingFact{NextFundingTime: &nextFunding}}
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{{Records: []adapter.IncomeRecord{{
		ExternalTransactionID: "one", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-1", OccurredAt: now.Add(-time.Hour),
	}}}}}
	confirmer := &pollerConfirmer{confirmations: []IncomeConfirmation{{NextFundingTime: &nextFunding}}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{coordinatorFactory: coordinatorFactory{facts: facts}, income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, confirmer, NewWeightedLimiter(30), PollerConfig{Now: func() time.Time { return now }})

	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(facts.requests) != 0 {
		t.Fatalf("poller performed %d duplicate Funding fact lookups", len(facts.requests))
	}
	if got := poller.NextDue(route); !got.Equal(nextFunding.Add(10 * time.Second)) {
		t.Fatalf("next due = %s", got)
	}
}

func TestIncomePollUsesNextFundingTimeAndHealthyPeriodicJitter(t *testing.T) {
	now := time.Unix(3000, 0).UTC()
	firstPollAt := now
	route := pollCandidate(33, now)
	nextFunding := now.Add(5 * time.Minute)
	reader := &pollerIncomeReader{pages: []adapter.IncomeHistoryPage{{Records: []adapter.IncomeRecord{{ExternalTransactionID: "one", IncomeType: "FUNDING_FEE", Symbol: "BTCUSDT", Asset: "USDT", SignedAmountDecimal: "-1", OccurredAt: now.Add(-time.Minute)}}}}}
	registry := adapter.NewRegistry()
	registry.Register(route.Route.Implementation(), pollerFactory{income: reader})
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{route}}, pollerCredentials{}, &pollerConfirmer{confirmations: []IncomeConfirmation{{NextFundingTime: &nextFunding}}}, NewWeightedLimiter(30), PollerConfig{
		Now: func() time.Time { return now }, Jitter: func(time.Duration) time.Duration { return 45 * time.Second },
	})
	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := poller.NextDue(route); !got.Equal(nextFunding.Add(10 * time.Second)) {
		t.Fatalf("next Funding due = %s", got)
	}

	// With no nearer Funding fact, healthy repair is 15m plus bounded jitter.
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
	alerts := 0
	poller := NewPoller(registry, &pollerSource{routes: []ReconciliationCandidate{failing, healthy}}, pollerCredentials{}, &pollerConfirmer{}, NewWeightedLimiter(30), PollerConfig{
		Now: func() time.Time { return now }, Alert: func(candidate ReconciliationCandidate, _ error) {
			if candidate.Route == failing.Route {
				alerts++
			}
		},
	})

	if err := poller.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.requests) != 1 || reader.requests[0].Route != healthy.Route {
		t.Fatalf("healthy route requests = %+v", reader.requests)
	}
	if got := poller.NextDue(failing); !got.IsZero() {
		t.Fatalf("terminal unsupported route remained scheduled at %s", got)
	}
	if alerts != 1 {
		t.Fatalf("terminal unsupported route alerts = %d", alerts)
	}
}

func pollCandidate(venueID int64, now time.Time) ReconciliationCandidate {
	return ReconciliationCandidate{
		SessionID: "session", PortfolioID: 10, UserID: 20,
		Route:     adapter.Route{VenueID: venueID, Exchange: domain.Exchange(88), Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
		StartedAt: now.Add(-time.Hour),
	}
}
