//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/catalog"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange"
	"github.com/hushine-tech/core-service/internal/httpserver"
	"github.com/hushine-tech/core-service/internal/repository"
	"github.com/hushine-tech/core-service/internal/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestTimescaleHTTPCreateAndGRPC exercises the same paths as scripts/integration_e2e.sh:
// POST /portfolios creates a backtest portfolio context, then gRPC reads/updates
// backtest wallet state against TimescaleDB.
func TestTimescaleHTTPCreateAndGRPC(t *testing.T) {
	dsn := os.Getenv("TIMESCALEDB_DSN")
	if dsn == "" {
		dsn = "host=192.168.88.10 port=5432 user=postgres password=postgres dbname=portfolio sslmode=disable"
	}
	repo, err := repository.NewTimescaleRepository(dsn, nil)
	if err != nil {
		t.Skipf("skip: cannot connect to TimescaleDB (%v). Set TIMESCALEDB_DSN or ensure DB is up.", err)
	}

	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	btName := "int-bt-" + suffix
	username := "int-user-" + suffix

	h := httpserver.NewHandler(repo)
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	// --- gRPC server in-process (mock Binance) ---
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	mock := exchange.NewIntegrationMockFetcher()
	router := exchange.NewAdapterRouter(map[exchange.ExchangeTarget]exchange.OnlineInfoFetcher{
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvLive}: mock,
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}: mock,
	}, repo.GetPortfolioState)
	symCat := catalog.NewWithFetchers(0,
		func(context.Context) ([]string, error) { return []string{"BTCUSDT", "ETHUSDT"}, nil },
		func(context.Context) ([]string, error) { return []string{"BTCUSDT", "ETHUSDT"}, nil },
	)
	portfoliov1.RegisterPortfolioServiceServer(grpcSrv, service.NewPortfolioGRPCService(repo, router, symCat, nil))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() { grpcSrv.Stop() })

	grpcAddr := lis.Addr().String()
	conn, err := grpc.DialContext(ctx, grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	cli := portfoliov1.NewPortfolioServiceClient(conn)
	userID := createUser(t, cli, username)

	// --- Backtest portfolio context; venue is created explicitly after the portfolio. ---
	btBody := fmt.Sprintf(`{"user_id":%d,"name":%q,"environment":0}`, userID, btName)
	btID := mustPostPortfolio(t, ts.URL, btBody)
	if _, err := cli.CreateVenue(ctx, &portfoliov1.CreateVenueRequest{
		UserId:       userID,
		PortfolioId:    btID,
		Exchange:     int32(domain.ExchangeBinance),
		Market:       int32(domain.MarketPerpetualFutures),
		Environment:  int32(domain.EnvironmentBacktest),
		Status:       int32(domain.VenueStatusActive),
		DisplayName:  "backtest-bootstrap",
		MarginMode:   int32(domain.MarginModeCross),
		PositionMode: int32(domain.PositionModeOneWay),
	}); err != nil {
		t.Fatalf("CreateVenue backtest: %v", err)
	}

	ls, err := cli.ListSymbols(ctx, &portfoliov1.ListSymbolsRequest{Market: "spot", Query: "ETH", Limit: 5})
	if err != nil {
		t.Fatalf("ListSymbols: %v", err)
	}
	if len(ls.GetSymbols()) != 1 || ls.GetSymbols()[0] != "ETHUSDT" {
		t.Fatalf("ListSymbols: %v", ls.GetSymbols())
	}

	// Backtest: initial portfolio read
	g1, err := cli.GetPortfolioSnapshot(ctx, &portfoliov1.GetPortfolioSnapshotRequest{PortfolioId: btID, UserId: userID})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot backtest: %v", err)
	}
	if g1.GetSnapshot().GetWallet().GetFutures().GetWalletBalance() != 0 {
		t.Fatalf("backtest initial futures.wallet_balance want 0 got %f", g1.GetSnapshot().GetWallet().GetFutures().GetWalletBalance())
	}
}

// TestRegistryGRPC exercises CreatePortfolio / ListPortfolios / GetPortfolio over gRPC.
func TestRegistryGRPC(t *testing.T) {
	dsn := os.Getenv("TIMESCALEDB_DSN")
	if dsn == "" {
		dsn = "host=192.168.88.10 port=5432 user=postgres password=postgres dbname=portfolio sslmode=disable"
	}
	repo, err := repository.NewTimescaleRepository(dsn, nil)
	if err != nil {
		t.Skipf("skip: cannot connect to TimescaleDB (%v). Set TIMESCALEDB_DSN or ensure DB is up.", err)
	}

	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	name := "int-grpc-reg-" + suffix
	username := "int-user-" + suffix

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	mock := exchange.NewIntegrationMockFetcher()
	router := exchange.NewAdapterRouter(map[exchange.ExchangeTarget]exchange.OnlineInfoFetcher{
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvLive}: mock,
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}: mock,
	}, repo.GetPortfolioState)
	symCat := catalog.NewWithFetchers(0,
		func(context.Context) ([]string, error) { return []string{"BTCUSDT"}, nil },
		func(context.Context) ([]string, error) { return []string{"BTCUSDT"}, nil },
	)
	portfoliov1.RegisterPortfolioServiceServer(grpcSrv, service.NewPortfolioGRPCService(repo, router, symCat, nil))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() { grpcSrv.Stop() })

	conn, err := grpc.DialContext(ctx, lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	cli := portfoliov1.NewPortfolioServiceClient(conn)
	userID := createUser(t, cli, username)

	created, err := cli.CreatePortfolio(ctx, &portfoliov1.CreatePortfolioRequest{
		Name:        name,
		Environment: int32(domain.EnvironmentBacktest),
		UserId:      userID,
	})
	if err != nil {
		t.Fatalf("CreatePortfolio: %v", err)
	}
	if created.GetPortfolioId() == 0 || created.GetName() != name {
		t.Fatalf("CreatePortfolio response: %+v", created)
	}

	list, err := cli.ListPortfolios(ctx, &portfoliov1.ListPortfoliosRequest{UserId: userID})
	if err != nil {
		t.Fatalf("ListPortfolios: %v", err)
	}
	var found bool
	for _, a := range list.GetPortfolios() {
		if a.GetPortfolioId() == created.GetPortfolioId() {
			found = true
			if a.GetName() != name {
				t.Fatalf("list name want %q got %q", name, a.GetName())
			}
		}
	}
	if !found {
		t.Fatalf("created portfolio %d not in list", created.GetPortfolioId())
	}

	got, err := cli.GetPortfolio(ctx, &portfoliov1.GetPortfolioRequest{PortfolioId: created.GetPortfolioId(), UserId: userID})
	if err != nil {
		t.Fatalf("GetPortfolio: %v", err)
	}
	if got.GetPortfolio().GetName() != name {
		t.Fatalf("GetPortfolio name want %q got %q", name, got.GetPortfolio().GetName())
	}
}

// TestBacktestFuturesVenueWalletBootstrap persists futures wallet state via venue creation.
func TestBacktestFuturesVenueWalletBootstrap(t *testing.T) {
	dsn := os.Getenv("TIMESCALEDB_DSN")
	if dsn == "" {
		dsn = "host=192.168.88.10 port=5432 user=postgres password=postgres dbname=portfolio sslmode=disable"
	}
	repo, err := repository.NewTimescaleRepository(dsn, nil)
	if err != nil {
		t.Skipf("skip: cannot connect to TimescaleDB (%v). Set TIMESCALEDB_DSN or ensure DB is up.", err)
	}

	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	name := "int-wb-" + suffix
	username := "int-user-" + suffix

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	mock := exchange.NewIntegrationMockFetcher()
	router := exchange.NewAdapterRouter(map[exchange.ExchangeTarget]exchange.OnlineInfoFetcher{
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvLive}: mock,
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}: mock,
	}, repo.GetPortfolioState)
	symCat := catalog.NewWithFetchers(0,
		func(context.Context) ([]string, error) { return []string{"BTCUSDT", "ETHUSDT"}, nil },
		func(context.Context) ([]string, error) { return []string{"BTCUSDT", "ETHUSDT"}, nil },
	)
	portfoliov1.RegisterPortfolioServiceServer(grpcSrv, service.NewPortfolioGRPCService(repo, router, symCat, nil))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() { grpcSrv.Stop() })

	conn, err := grpc.DialContext(ctx, lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	cli := portfoliov1.NewPortfolioServiceClient(conn)
	userID := createUser(t, cli, username)

	created, err := cli.CreatePortfolio(ctx, &portfoliov1.CreatePortfolioRequest{Name: name, Environment: int32(domain.EnvironmentBacktest), UserId: userID})
	if err != nil {
		t.Fatalf("CreatePortfolio: %v", err)
	}
	_, err = cli.CreateVenue(ctx, &portfoliov1.CreateVenueRequest{
		UserId:           userID,
		PortfolioId:        created.GetPortfolioId(),
		Exchange:         int32(domain.ExchangeBinance),
		Market:           int32(domain.MarketPerpetualFutures),
		Environment:      int32(domain.EnvironmentBacktest),
		Status:           int32(domain.VenueStatusActive),
		DisplayName:      "backtest-bootstrap",
		TotalValue:       3500,
		WalletBalance:    3500,
		AvailableBalance: 3500,
		Futures: &portfoliov1.FuturesWallet{
			MarginMode: "isolated", PositionMode: "one_way",
			InitialBalance:   3500,
			WalletBalance:    3500,
			AvailableBalance: 3500,
			MarginBalance:    3500,
			Positions: []*portfoliov1.FuturesPosition{
				{Symbol: "BTCUSDT", InitialBalance: 2000, Leverage: 10, FeeRate: 0.0004},
				{Symbol: "ETHUSDT", InitialBalance: 1500, Leverage: 10, FeeRate: 0.0004},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateVenue: %v", err)
	}

	g, err := cli.GetPortfolioSnapshot(ctx, &portfoliov1.GetPortfolioSnapshotRequest{PortfolioId: created.GetPortfolioId(), UserId: userID})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot: %v", err)
	}
	if g.GetSnapshot().GetWallet().GetTotalValue() <= 0 {
		t.Fatalf("expected positive total_value, got %f", g.GetSnapshot().GetWallet().GetTotalValue())
	}
	if len(g.GetSnapshot().GetWallet().GetFutures().GetPositions()) != 2 {
		t.Fatalf("futures positions: %d", len(g.GetSnapshot().GetWallet().GetFutures().GetPositions()))
	}
}

func createUser(t *testing.T, cli portfoliov1.PortfolioServiceClient, username string) int64 {
	t.Helper()
	resp, err := cli.CreateUser(context.Background(), &portfoliov1.CreateUserRequest{
		Username: username,
		Password: "integration-pass-123",
	})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if resp.GetUser() == nil || resp.GetUser().GetId() == 0 {
		t.Fatal("CreateUser returned empty user")
	}
	return resp.GetUser().GetId()
}

func mustPostPortfolio(t *testing.T, baseURL, jsonBody string) int64 {
	t.Helper()
	resp, err := http.Post(baseURL+"/portfolios", "application/json", bytes.NewReader([]byte(jsonBody)))
	if err != nil {
		t.Fatalf("POST /portfolios: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /portfolios: status %d body %s", resp.StatusCode, string(body))
	}
	var out struct {
		PortfolioID int64 `json:"portfolio_id"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode response: %v body %s", err, string(body))
	}
	if out.PortfolioID == 0 {
		t.Fatalf("missing portfolio_id in %s", string(body))
	}
	return out.PortfolioID
}
