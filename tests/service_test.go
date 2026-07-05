package tests

import (
	"context"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/catalog"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange"
	"github.com/hushine-tech/core-service/internal/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testsUserID int64 = 1

func testCatalog() *catalog.Catalog {
	return catalog.NewWithFetchers(time.Hour,
		func(ctx context.Context) ([]string, error) { return []string{"BTCUSDT", "ETHUSDT"}, nil },
		func(ctx context.Context) ([]string, error) { return []string{"BTCUSDT", "ETHUSDT"}, nil },
	)
}

// setupService creates a service with one pre-seeded backtest portfolio (ID=1, balance=10000).
func setupService(t *testing.T) (*service.PortfolioGRPCService, *mockRepo, int64) {
	t.Helper()
	repo := newMockRepo()
	ctx := context.Background()

	id, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      testsUserID,
		Name:        "test-backtest",
		Environment: domain.EnvironmentBacktest,
		CreatedAt:   time.Now(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	venue, err := repo.CreateVenue(ctx, domain.Venue{
		UserID:       testsUserID,
		PortfolioID:    &id,
		Exchange:     domain.ExchangeBinance,
		Market:       domain.MarketPerpetualFutures,
		Environment:  domain.EnvironmentBacktest,
		Status:       domain.VenueStatusActive,
		APIKey:       "sim_btv_00000000000000000000000000000000",
		MarginMode:   domain.MarginModeCross,
		PositionMode: domain.PositionModeOneWay,
		CreatedAt:    time.Now().UTC(),
		UpdatedAt:    time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create venue: %v", err)
	}

	info := domain.OnlinePortfolioInfo{
		PortfolioID:   id,
		Environment: domain.EnvironmentBacktest,
		Futures: domain.FuturesWallet{
			MarginMode:         "cross",
			PositionMode:       "one_way",
			InitialBalance:     10000,
			WalletBalance:      10000,
			AvailableBalance:   10000,
			TotalMarginBalance: 10000,
			MarginBalance:      10000,
		},
		WalletBalance:    10000,
		AvailableBalance: 10000,
		TotalValue:       10000,
		UpdatedAt:        time.Now(),
	}
	_ = repo.UpsertVenueWalletState(ctx, venue, info)
	_ = repo.UpdatePortfolioState(ctx, info)

	router := exchange.NewAdapterRouter(nil, repo.GetPortfolioState)
	return service.NewPortfolioGRPCService(repo, router, testCatalog(), nil), repo, id
}

func seedBinancePerpVenue(t *testing.T, repo *mockRepo, portfolioID int64, env domain.Environment, apiKey, apiSecret string) *credential.Manager {
	t.Helper()
	credManager, err := credential.NewManager("0123456789abcdef0123456789abcdef", "v1")
	if err != nil {
		t.Fatalf("credential manager: %v", err)
	}
	encryptedCredential, err := credManager.Encrypt(`{"api_key":"` + apiKey + `","api_secret":"` + apiSecret + `"}`)
	if err != nil {
		t.Fatalf("encrypt venue credential: %v", err)
	}
	_, err = repo.CreateVenue(context.Background(), domain.Venue{
		UserID:         testsUserID,
		PortfolioID:      &portfolioID,
		Exchange:       domain.ExchangeBinance,
		Market:         domain.MarketPerpetualFutures,
		Environment:    env,
		Status:         domain.VenueStatusActive,
		APIKey:         apiKey,
		CredentialInfo: encryptedCredential,
		MarginMode:     domain.MarginModeCross,
		PositionMode:   domain.PositionModeOneWay,
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create venue: %v", err)
	}
	return credManager
}

func TestGetPortfolioSnapshot_Backtest(t *testing.T) {
	svc, _, id := setupService(t)
	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: id,
		UserId:    testsUserID,
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot: %v", err)
	}
	w := resp.GetSnapshot().GetWallet()
	if w == nil {
		t.Fatal("expected wallet")
	}
	if w.GetFutures().GetWalletBalance() != 10000 {
		t.Fatalf("unexpected futures.wallet_balance: %f", w.GetFutures().GetWalletBalance())
	}
	if w.GetEnvironment() != int32(domain.EnvironmentBacktest) {
		t.Fatalf("expected environment=0 (backtest), got %d", w.GetEnvironment())
	}
}

func TestUpdatePortfolioSnapshot_TestnetFetchesExchangeAndRefreshesStoredState(t *testing.T) {
	repo := newMockRepo()
	ctx := context.Background()
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      testsUserID,
		Name:        "testnet",
		Environment: domain.EnvironmentDemo,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}
	credManager := seedBinancePerpVenue(t, repo, portfolioID, domain.EnvironmentDemo, "test-key", "test-secret")
	_ = repo.UpdatePortfolioState(ctx, domain.OnlinePortfolioInfo{
		PortfolioID:   portfolioID,
		Environment: domain.EnvironmentDemo,
		Futures: domain.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			WalletBalance:    100,
			MarginBalance:    100,
			AvailableBalance: 100,
		},
		WalletBalance:    100,
		AvailableBalance: 100,
		TotalValue:       100,
		UpdatedAt:        time.Now().Add(-time.Hour),
	})

	exchangeInfo := domain.OnlinePortfolioInfo{
		Futures: domain.FuturesWallet{
			MarginMode:         "cross",
			PositionMode:       "one_way",
			WalletBalance:      4321,
			MarginBalance:      4310,
			AvailableBalance:   4200,
			TotalMarginBalance: 4310,
		},
		WalletBalance:    4321,
		AvailableBalance: 4200,
		TotalValue:       4321,
		UpdatedAt:        time.Now().UTC(),
	}
	reader := &testPortfolioSnapshotReader{info: exchangeInfo}
	router := exchange.NewAdapterRouter(nil, func(_ context.Context, _ int64) (domain.OnlinePortfolioInfo, error) {
		t.Fatal("testnet portfolio snapshot must not read local wallet state")
		return domain.OnlinePortfolioInfo{}, nil
	})
	registry := newBinancePerpSnapshotRegistry(reader, domain.EnvironmentDemo)
	svc := service.NewPortfolioGRPCService(repo, router, testCatalog(), nil, service.WithCredentialManager(credManager), service.WithExchangeRegistry(registry))

	resp, err := svc.UpdatePortfolioSnapshot(ctx, &portfoliov1.UpdatePortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:    testsUserID,
	})
	if err != nil {
		t.Fatalf("UpdatePortfolioSnapshot: %v", err)
	}
	wallet := resp.GetSnapshot().GetWallet()
	if wallet.GetEnvironment() != int32(domain.EnvironmentDemo) {
		t.Fatalf("expected environment=1, got %d", wallet.GetEnvironment())
	}
	if got := wallet.GetFutures().GetWalletBalance(); got != 4321 {
		t.Fatalf("expected exchange wallet balance, got %f", got)
	}
	if reader.seen.Credential.Metadata["api_key"] != "test-key" || reader.seen.Credential.Metadata["api_secret"] != "test-secret" {
		t.Fatalf("exchange snapshot did not receive venue credentials: %+v", reader.seen.Credential.Metadata)
	}

	stored, err := repo.GetPortfolioState(ctx, portfolioID)
	if err != nil {
		t.Fatalf("GetPortfolioState: %v", err)
	}
	if stored.WalletBalance != 4321 || stored.AvailableBalance != 4200 {
		t.Fatalf("stored state was not refreshed from exchange: %+v", stored)
	}
}

func TestCreatePortfolio_BacktestDoesNotCreateDefaultVenue(t *testing.T) {
	repo := newMockRepo()
	router := exchange.NewAdapterRouter(nil, repo.GetPortfolioState)
	svc := service.NewPortfolioGRPCService(repo, router, testCatalog(), nil)

	resp, err := svc.CreatePortfolio(context.Background(), &portfoliov1.CreatePortfolioRequest{
		Name:        "backtest",
		Environment: int32(domain.EnvironmentBacktest),
		UserId:      testsUserID,
	})
	if err != nil {
		t.Fatalf("CreatePortfolio: %v", err)
	}

	if len(repo.snapshots) != 0 {
		t.Fatalf("unexpected snapshot log: %+v", repo.snapshots)
	}
	if resp.GetPortfolioId() == 0 {
		t.Fatal("portfolio_id = 0, want persisted portfolio")
	}
	if len(repo.venues) != 0 {
		t.Fatalf("venues len = %d, want 0", len(repo.venues))
	}
}

func TestGetPortfolioSnapshot_ZeroPortfolioID(t *testing.T) {
	svc, _, _ := setupService(t)
	_, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: 0,
		UserId:    testsUserID,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", status.Code(err))
	}
}

func TestGetPortfolioSnapshot_NotFound(t *testing.T) {
	svc, _, _ := setupService(t)
	_, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: 9999,
		UserId:    testsUserID,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", status.Code(err))
	}
}

func TestUpdatePortfolioSnapshot_Live_NoAdapter(t *testing.T) {
	repo := newMockRepo()
	ctx := context.Background()
	id, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      testsUserID,
		Name:        "live",
		Environment: domain.EnvironmentLive,
		CreatedAt:   time.Now(),
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	credManager := seedBinancePerpVenue(t, repo, id, domain.EnvironmentLive, "live-key", "live-secret")
	router := exchange.NewAdapterRouter(nil, repo.GetPortfolioState)
	svc := service.NewPortfolioGRPCService(repo, router, testCatalog(), nil, service.WithCredentialManager(credManager))

	_, err = svc.UpdatePortfolioSnapshot(ctx, &portfoliov1.UpdatePortfolioSnapshotRequest{PortfolioId: id, UserId: testsUserID})
	if err == nil {
		t.Fatal("expected error")
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %s", status.Code(err))
	}
}

// TestGetPortfolioSnapshot_DoesNotWriteSnapshot verifies that reads do not
// append snapshot rows.
func TestGetPortfolioSnapshot_DoesNotWriteSnapshot(t *testing.T) {
	svc, repo, id := setupService(t)
	ctx := context.Background()

	before := len(repo.snapshots)
	_, err := svc.GetPortfolioSnapshot(ctx, &portfoliov1.GetPortfolioSnapshotRequest{PortfolioId: id, UserId: testsUserID})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot: %v", err)
	}
	if len(repo.snapshots) != before {
		t.Fatalf("expected no new snapshot, got %d new", len(repo.snapshots)-before)
	}
}

// TestUpdatePortfolioSnapshot_NoSnapshotReason verifies that update without
// snapshot_reason writes no snapshot.
func TestUpdatePortfolioSnapshot_NoSnapshotReason(t *testing.T) {
	svc, repo, id := setupService(t)
	ctx := context.Background()
	before := len(repo.snapshots)

	_, err := svc.UpdatePortfolioSnapshot(ctx, &portfoliov1.UpdatePortfolioSnapshotRequest{
		PortfolioId:      id,
		UserId:         testsUserID,
		SnapshotReason: 0, // no snapshot
	})
	if err != nil {
		t.Fatalf("UpdatePortfolioSnapshot: %v", err)
	}
	if len(repo.snapshots) != before {
		t.Fatalf("expected no snapshot, got %d new", len(repo.snapshots)-before)
	}
}

// TestUpdatePortfolioSnapshot_WithSnapshotReason verifies that snapshot_reason>0 writes a snapshot.
func TestUpdatePortfolioSnapshot_WithSnapshotReason(t *testing.T) {
	svc, repo, id := setupService(t)
	ctx := context.Background()
	before := len(repo.snapshots)

	_, err := svc.UpdatePortfolioSnapshot(ctx, &portfoliov1.UpdatePortfolioSnapshotRequest{
		PortfolioId:      id,
		UserId:         testsUserID,
		SnapshotReason: 1, // order_fill
	})
	if err != nil {
		t.Fatalf("UpdatePortfolioSnapshot: %v", err)
	}
	if len(repo.snapshots) != before+1 {
		t.Fatalf("expected 1 new snapshot, got %d", len(repo.snapshots)-before)
	}
	if repo.snapshots[before] != domain.SnapshotReasonOrderFill {
		t.Fatalf("expected reason OrderFill, got %d", repo.snapshots[before])
	}
}

func TestUpdatePortfolioSnapshot_ZeroPortfolioID(t *testing.T) {
	svc, _, _ := setupService(t)
	_, err := svc.UpdatePortfolioSnapshot(context.Background(), &portfoliov1.UpdatePortfolioSnapshotRequest{
		PortfolioId: 0,
		UserId:    testsUserID,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", status.Code(err))
	}
}

func TestListSymbols(t *testing.T) {
	svc, _, _ := setupService(t)
	ctx := context.Background()
	resp, err := svc.ListSymbols(ctx, &portfoliov1.ListSymbolsRequest{Market: "spot", Query: "BTC", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetSymbols()) != 1 || resp.GetSymbols()[0] != "BTCUSDT" {
		t.Fatalf("symbols: %v", resp.GetSymbols())
	}
	if resp.GetStale() {
		t.Fatal("unexpected stale")
	}
}
