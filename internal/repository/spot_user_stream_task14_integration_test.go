//go:build integration

package repository_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	exchangeadapter "github.com/hushine-tech/core-service/internal/exchange/adapter"
	exchangebinance "github.com/hushine-tech/core-service/internal/exchange/binance"
	"github.com/hushine-tech/core-service/internal/exchange/binance/mockserver"
	"github.com/hushine-tech/core-service/internal/income"
	orderexecutor "github.com/hushine-tech/core-service/internal/order/executor"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/core-service/internal/order/portfoliometa"
	"github.com/hushine-tech/core-service/internal/reconciliation"
	corerepository "github.com/hushine-tech/core-service/internal/repository"
	_ "github.com/lib/pq"
)

func TestSpotUserDataOrderRepairDurablyMutatesOnlySpotWallet(t *testing.T) {
	repo, ctx := task14TimescaleRepo(t)
	user, err := repo.CreateUser(ctx, domain.User{
		Username: fmt.Sprintf("task14-spot-stream-user-%d", time.Now().UnixNano()), PasswordHash: "test-hash", CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db, openErr := sql.Open("postgres", task14TimescaleDSN())
		if openErr != nil {
			t.Errorf("open Task 14 Timescale cleanup: %v", openErr)
			return
		}
		defer db.Close()
		if _, cleanupErr := db.ExecContext(context.Background(), `DELETE FROM users WHERE id=$1`, user.ID); cleanupErr != nil {
			t.Errorf("clean up Task 14 Timescale fixture: %v", cleanupErr)
		}
	})
	seed := time.Now().UnixNano()
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID: user.ID, Name: fmt.Sprintf("task14-spot-stream-%d", seed), Environment: domain.EnvironmentDemo,
	})
	if err != nil {
		t.Fatal(err)
	}
	venue, err := repo.CreateVenue(ctx, domain.Venue{
		UserID: user.ID, PortfolioID: &portfolioID,
		Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Environment: domain.EnvironmentDemo,
		DisplayName: fmt.Sprintf("task14-spot-stream-venue-%d", seed), APIKey: fmt.Sprintf("key-%d", seed),
		CredentialInfo: "encrypted-test-value", CredentialKeyVersion: "v1", CredentialFingerprint: fmt.Sprintf("fp-%d", seed),
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := fmt.Sprintf("task14-spot-stream-session-%d", seed)
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID: sessionID, PortfolioID: portfolioID, UserID: user.ID,
		Environment: domain.EnvironmentDemo, Status: "running", RuntimeID: "runtime-task14-spot",
	}); err != nil {
		t.Fatal(err)
	}
	initial := domain.OnlinePortfolioInfo{
		PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
		Futures: domain.FuturesWallet{WalletBalance: 100, AvailableBalance: 90},
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "BTC", FreeDecimal: "0.90000000", LockedDecimal: "0",
		}}},
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 90,
	}
	if err := repo.UpdatePortfolioState(ctx, initial); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpsertVenueWalletState(ctx, venue, initial); err != nil {
		t.Fatal(err)
	}

	route := exchangeadapter.Route{
		VenueID: venue.VenueID, Exchange: domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}
	clientOrderID := fmt.Sprintf("task14-spot-stream-order-%d", seed)
	order := lifecycle.OpenOrder{
		SessionID: sessionID, PortfolioID: portfolioID, VenueID: venue.VenueID, UserID: user.ID,
		Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
		Side: "BUY", OrderID: fmt.Sprintf("local-task14-spot-%d", seed), ClientOrderID: clientOrderID,
		Symbol: "BTCUSDT", OrigQtyDecimal: "1",
	}
	mock := mockserver.New()
	mock.EnqueueScenario(mockserver.BinanceScenario{
		Market: domain.MarketSpot, Symbol: "BTCUSDT", Side: "BUY", PositionSide: "BOTH", OrigQty: 1, Price: 50000,
		Events: []mockserver.BinanceOrderEventStep{{Kind: mockserver.EventRESTTradesComplete, Fills: []mockserver.BinanceFill{{
			TradeID: "task14-spot-trade", Qty: 1, Price: 50000, Fee: 20, FeeAsset: "USDT",
		}}}},
	})
	server := mock.StartHTTP(t)
	defer server.Close()
	registry := exchangeadapter.NewRegistry()
	registry.Register(route.Implementation(), exchangebinance.NewFactoryWithEndpoints(route, nil, exchangebinance.Endpoints{
		RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http") + "/ws-api/v3",
	}))

	authoritative := &task14SpotAuthoritativeReader{snapshot: domain.OnlinePortfolioInfo{
		PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
			{Asset: "BTC", FreeDecimal: "1.00000000", LockedDecimal: "0"},
			{Asset: "BNB", FreeDecimal: "0.01000000", LockedDecimal: "0"},
		}},
		TotalValue: 50_000, WalletBalance: 50_000, AvailableBalance: 50_000,
	}}
	lifecycleRepairer := &task14SpotLifecycleRepairer{}
	coordinator := reconciliation.NewSpotCoordinator(
		lifecycleRepairer, authoritative, repo,
		reconciliation.NewThresholds(config.DefaultReconciliationConfig().Thresholds),
	)
	coordinatorAdapter := &task14SpotCoordinatorAdapter{
		coordinator: coordinator, completed: make(chan task14SpotRepairCompletion, 2),
	}
	reconnect := &task14SpotReconnectGate{completed: make(chan struct{}, 1)}
	streamStore := &task14SpotStreamStore{order: order, saved: make(chan lifecycle.Event, 1)}
	funding := &task14ForbiddenSpotFundingHandler{called: make(chan struct{}, 1)}
	manager := orderexecutor.NewUserDataStreamManager(
		registry,
		task14SpotMetaGetter{meta: portfoliometa.Meta{
			PortfolioID: portfolioID, VenueID: venue.VenueID, UserID: user.ID,
			Exchange: int32(route.Exchange), Environment: int32(route.Environment), Market: int32(route.Market),
			APIKey: "key", APISecret: "secret",
		}},
		streamStore,
		orderexecutor.UserDataStreamManagerConfig{
			SpotReconnectRepairer: reconnect, SpotOrderEventRepairer: coordinatorAdapter, FundingAccount: funding,
		},
	)
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	started, err := manager.SyncOnce(streamCtx)
	if err != nil || started != 1 {
		t.Fatalf("start actual Spot user-data stream: started=%d err=%v", started, err)
	}
	waitForTask14Condition(t, time.Second, "Spot WebSocket subscriber", func() bool { return mock.SubscriberCount() == 1 })
	select {
	case <-reconnect.completed:
	case <-time.After(time.Second):
		t.Fatal("Spot stream did not complete recovery before event delivery")
	}

	executor, err := registry.OrderExecutor(route)
	if err != nil {
		t.Fatal(err)
	}
	price := "50000"
	placed, err := executor.PlaceOrder(ctx, exchangeadapter.OrderRequest{
		UserID: user.ID, PortfolioID: portfolioID, VenueID: venue.VenueID,
		Exchange: route.Exchange, Environment: route.Environment, Market: route.Market,
		Symbol: "BTCUSDT", Side: "BUY", OrderType: "LIMIT", TimeInForce: "GTC",
		QtyDecimal: "1", PriceDecimal: &price, ClientOrderID: clientOrderID,
		Credential: exchangeadapter.ParsedCredential{
			Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
			Metadata: map[string]string{"api_key": "key", "api_secret": "secret"},
			Raw:      json.RawMessage(`{"api_key":"key","api_secret":"secret"}`),
		},
	})
	if err != nil || placed.Status != "FILLED" {
		t.Fatalf("place actual Spot order: result=%+v err=%v", placed, err)
	}
	streamStore.SetExchangeOrderID(placed.ExchangeOrderID)
	lifecycleRepairer.SetIdentity(domain.SpotRepairIdentity{
		VenueID: venue.VenueID, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot,
		Symbol: "BTCUSDT", ExchangeOrderID: placed.ExchangeOrderID, ExchangeTradeID: "task14-spot-trade",
	})
	mock.EmitSpotOrderEvent(mockserver.BinanceOrderEvent{
		EventTime: time.Now().UTC(), Symbol: "BTCUSDT", ClientOrderID: clientOrderID,
		ExchangeOrderID: placed.ExchangeOrderID, ExchangeTradeID: "task14-spot-trade",
		Side: "BUY", OrderType: "LIMIT", TimeInForce: "GTC", ExecutionType: "TRADE", OrderStatus: "FILLED",
		OrigQtyDecimal: "1", PriceDecimal: "50000", LastFilledQtyDecimal: "1", LastFilledPriceDecimal: "50000",
		LastQuoteQtyDecimal: "50000", AccumulatedFilledQtyDecimal: "1", CumulativeQuoteQtyDecimal: "50000",
		FeeDecimal: "20", FeeAsset: "USDT",
	})
	select {
	case saved := <-streamStore.saved:
		if saved.Market != int32(domain.MarketSpot) || saved.OrderStatus != "FILLED" || saved.FillDelta.QtyDecimal != "1" {
			t.Fatalf("persisted actual Spot lifecycle = %+v", saved)
		}
	case <-time.After(time.Second):
		t.Fatal("actual Spot parser/manager did not persist the lifecycle event")
	}
	var completion task14SpotRepairCompletion
	select {
	case completion = <-coordinatorAdapter.completed:
		if completion.err != nil {
			t.Fatalf("production SpotCoordinator repair: %v", completion.err)
		}
	case <-time.After(time.Second):
		t.Fatal("actual manager order-event callback did not complete production SpotCoordinator repair")
	}

	assertTask14SpotOnlyMutation(t, ctx, repo, portfolioID, sessionID)
	if err := coordinatorAdapter.ReconcileSpotOrderEvent(ctx, completion.request); err != nil {
		t.Fatalf("duplicate production SpotCoordinator callback: %v", err)
	}
	select {
	case duplicate := <-coordinatorAdapter.completed:
		if duplicate.err != nil || duplicate.request.RunID != completion.request.RunID {
			t.Fatalf("duplicate completion = %+v", duplicate)
		}
	case <-time.After(time.Second):
		t.Fatal("duplicate Spot repair did not return")
	}
	assertTask14SpotOnlyMutation(t, ctx, repo, portfolioID, sessionID)

	runs, total, hasMore, err := repo.ListReconciliationRuns(ctx, sessionID, user.ID, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || hasMore || len(runs) != 1 || runs[0].RunID != completion.request.RunID ||
		authoritative.Calls() != 1 || lifecycleRepairer.Calls() != 1 {
		t.Fatalf("durable Spot idempotency runs=%+v total=%d has_more=%t authoritative_reads=%d lifecycle_repairs=%d, want one exact run/1/1", runs, total, hasMore, authoritative.Calls(), lifecycleRepairer.Calls())
	}
	select {
	case <-funding.called:
		t.Fatal("Spot user-data event entered Funding account application")
	default:
	}
	if got := mock.Count(http.MethodGet, "/fapi/v1/income"); got != 0 {
		t.Fatalf("Spot user-data repair emitted %d Funding Income requests", got)
	}
}

func assertTask14SpotOnlyMutation(t *testing.T, ctx context.Context, repo *corerepository.TimescaleRepository, portfolioID int64, sessionID string) {
	t.Helper()
	state, err := repo.GetPortfolioState(ctx, portfolioID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Futures.WalletBalance != 100 || state.Futures.AvailableBalance != 90 {
		t.Fatalf("Spot repair changed Futures wallet = %+v", state.Futures)
	}
	if len(state.Spot.Assets) != 2 || state.Spot.Assets[0].Asset != "BTC" || state.Spot.Assets[0].FreeDecimal != "1.00000000" ||
		state.Spot.Assets[1].Asset != "BNB" || state.Spot.Assets[1].FreeDecimal != "0.01000000" {
		t.Fatalf("durable Spot wallet = %+v", state.Spot.Assets)
	}
	fundingEntries, err := repo.ListAfter(ctx, sessionID, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(fundingEntries) != 0 {
		t.Fatalf("Spot repair created Funding Income entries = %+v", fundingEntries)
	}
}

type task14SpotCoordinatorAdapter struct {
	coordinator *reconciliation.SpotCoordinator
	completed   chan task14SpotRepairCompletion
}

type task14SpotRepairCompletion struct {
	request orderexecutor.SpotOrderEventRepairRequest
	err     error
}

func (a *task14SpotCoordinatorAdapter) ReconcileSpotOrderEvent(ctx context.Context, req orderexecutor.SpotOrderEventRepairRequest) error {
	_, err := a.coordinator.Reconcile(ctx, reconciliation.SpotRepairRequest{
		RunID: req.RunID, PortfolioID: req.PortfolioID, VenueID: req.VenueID, UserID: req.UserID,
		SessionID: req.SessionID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
		RepairSource: reconciliation.SpotRepairSourceOrderEvent, TriggeredAt: req.TriggeredAt,
	})
	a.completed <- task14SpotRepairCompletion{request: req, err: err}
	return err
}

type task14SpotReconnectGate struct{ completed chan struct{} }

func (g *task14SpotReconnectGate) ReconcileSpotReconnect(context.Context, orderexecutor.SpotReconnectRepairRequest) error {
	g.completed <- struct{}{}
	return nil
}

type task14SpotAuthoritativeReader struct {
	mu       sync.Mutex
	snapshot domain.OnlinePortfolioInfo
	calls    int
}

func (r *task14SpotAuthoritativeReader) ReadSpotAccount(context.Context, reconciliation.SpotRepairRequest) (domain.OnlinePortfolioInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return r.snapshot, nil
}

func (r *task14SpotAuthoritativeReader) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type task14SpotLifecycleRepairer struct {
	mu       sync.Mutex
	identity domain.SpotRepairIdentity
	calls    int
}

func (r *task14SpotLifecycleRepairer) SetIdentity(identity domain.SpotRepairIdentity) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.identity = identity
}

func (r *task14SpotLifecycleRepairer) RecoverSpotRoute(context.Context, reconciliation.SpotRepairRequest) ([]domain.SpotRepairIdentity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return []domain.SpotRepairIdentity{r.identity}, nil
}

func (r *task14SpotLifecycleRepairer) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type task14SpotMetaGetter struct{ meta portfoliometa.Meta }

func (g task14SpotMetaGetter) Get(context.Context, int64, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, nil
}

func (g task14SpotMetaGetter) GetForVenue(context.Context, int64, int64, int32, int32, int32) (portfoliometa.Meta, error) {
	return g.meta, nil
}

type task14SpotStreamStore struct {
	mu    sync.Mutex
	order lifecycle.OpenOrder
	saved chan lifecycle.Event
}

func (s *task14SpotStreamStore) SetExchangeOrderID(exchangeOrderID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.order.ExchangeOrderID = exchangeOrderID
}

func (s *task14SpotStreamStore) ListOpenOrders(context.Context, int) ([]lifecycle.OpenOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []lifecycle.OpenOrder{s.order}, nil
}

func (s *task14SpotStreamStore) ListOpenOrdersForRoute(context.Context, int64, int64, int32, int32, int32) ([]lifecycle.OpenOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []lifecycle.OpenOrder{s.order}, nil
}

func (s *task14SpotStreamStore) ResolveOpenOrderByExchangeRef(_ context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (lifecycle.OpenOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.order.VenueID != venueID || s.order.Exchange != exchange || s.order.Market != market || !strings.EqualFold(s.order.Symbol, symbol) {
		return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
	}
	if exchangeOrderID != "" && s.order.ExchangeOrderID == exchangeOrderID || clientOrderID != "" && s.order.ClientOrderID == clientOrderID {
		return s.order, nil
	}
	return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
}

func (s *task14SpotStreamStore) SaveLifecycleEvent(_ context.Context, event lifecycle.Event) (lifecycle.Event, error) {
	event.EventID = 1
	s.saved <- event
	return event, nil
}

func (*task14SpotStreamStore) SaveRecoverySignal(context.Context, lifecycle.RecoverySignal) error {
	return nil
}

func (*task14SpotStreamStore) ListPendingRecoverySignals(context.Context, string) ([]lifecycle.RecoverySignal, error) {
	return nil, nil
}

func (*task14SpotStreamStore) MarkRecoveryResolved(context.Context, string, lifecycle.OrderState, time.Time) error {
	return nil
}

type task14ForbiddenSpotFundingHandler struct{ called chan struct{} }

func (h *task14ForbiddenSpotFundingHandler) HandleAccountEvent(context.Context, income.ReconciliationRoute, exchangeadapter.UserDataEvent) error {
	select {
	case h.called <- struct{}{}:
	default:
	}
	return nil
}

func waitForTask14Condition(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func task14TimescaleRepo(t *testing.T) (*corerepository.TimescaleRepository, context.Context) {
	t.Helper()
	dsn := task14TimescaleDSN()
	repo, err := corerepository.NewTimescaleRepository(dsn, nil)
	if err != nil {
		t.Skipf("skip: cannot connect to TimescaleDB (%v). Set canonical DATABASE_* fields or ensure DB is up.", err)
	}
	return repo, context.Background()
}

func task14TimescaleDSN() string {
	dsn := "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=portfolio sslmode=disable connect_timeout=1"
	if strings.TrimSpace(os.Getenv("DATABASE_HOST")) != "" {
		cfg := config.Default()
		_ = cfg.ApplyEnvOverrides()
		dsn = cfg.Database.DSN()
	}
	return dsn
}
