package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/gen/portfoliov1"
	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/credential"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/reconciliation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testPortfolioCredentialManager(t *testing.T) *credential.Manager {
	t.Helper()
	mgr, err := credential.NewManager("0123456789abcdef0123456789abcdef", "v1")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	return mgr
}

type snapshotFactory struct {
	reader adapter.PortfolioSnapshotReader
}

func (f snapshotFactory) CredentialValidator() (adapter.CredentialValidator, error) {
	return snapshotCredentialValidator{}, nil
}

func (f snapshotFactory) PortfolioSnapshotReader() (adapter.PortfolioSnapshotReader, error) {
	return f.reader, nil
}

func (f snapshotFactory) SymbolRulesReader() (adapter.SymbolRulesReader, error) {
	return nil, adapter.CapabilityUnsupported("symbol_rules_reader")
}

func (f snapshotFactory) OrderExecutor() (adapter.OrderExecutor, error) {
	return nil, adapter.CapabilityUnsupported("order_executor")
}

func (f snapshotFactory) OrderCapabilityProvider() (adapter.OrderCapabilityProvider, error) {
	return nil, adapter.CapabilityUnsupported("order_capability_provider")
}

func (f snapshotFactory) OrderStateReader() (adapter.OrderStateReader, error) {
	return nil, adapter.CapabilityUnsupported("order_state_reader")
}

func (f snapshotFactory) OrderCanceller() (adapter.OrderCanceller, error) {
	return nil, adapter.CapabilityUnsupported("order_canceller")
}

type snapshotCredentialValidator struct{}

func (snapshotCredentialValidator) ValidateCredential(_ context.Context, raw json.RawMessage) (adapter.ParsedCredential, error) {
	var payload map[string]string
	if err := json.Unmarshal(raw, &payload); err != nil {
		return adapter.ParsedCredential{}, err
	}
	if payload["api_key"] == "" || payload["api_secret"] == "" {
		return adapter.ParsedCredential{}, errors.New("missing credential")
	}
	return adapter.ParsedCredential{Raw: raw, Metadata: payload}, nil
}

type snapshotReader struct {
	calls int
	req   adapter.PortfolioSnapshotRequest
	resp  adapter.PortfolioSnapshot
}

func (r *snapshotReader) ReadPortfolioSnapshot(_ context.Context, req adapter.PortfolioSnapshotRequest) (adapter.PortfolioSnapshot, error) {
	r.calls++
	r.req = req
	if r.resp.UpdatedAt.IsZero() {
		r.resp.UpdatedAt = time.Unix(100, 0).UTC()
	}
	r.resp.UserID = req.UserID
	r.resp.PortfolioID = req.PortfolioID
	r.resp.VenueID = req.VenueID
	return r.resp, nil
}

type failingOnlineInfoFetcher struct {
	calls     int
	portfolio domain.Portfolio
	err       error
}

func (f *failingOnlineInfoFetcher) FetchOnlinePortfolioInfo(_ context.Context, portfolio domain.Portfolio) (domain.OnlinePortfolioInfo, error) {
	f.calls++
	f.portfolio = portfolio
	return domain.OnlinePortfolioInfo{}, f.err
}

type reconciliationCaptureRepo struct {
	*sessionStubRepo
	mu   sync.Mutex
	runs []domain.ReconciliationRun
}

type spotRepairCoordinatorCapture struct {
	reqs []reconciliation.SpotRepairRequest
	err  error
}

func (c *spotRepairCoordinatorCapture) Reconcile(_ context.Context, req reconciliation.SpotRepairRequest) (reconciliation.SpotRepairResult, error) {
	c.reqs = append(c.reqs, req)
	return reconciliation.SpotRepairResult{RunID: req.RunID, RepairSource: req.RepairSource, RepairStatus: reconciliation.SpotRepairStatusSucceeded}, c.err
}

func (r *reconciliationCaptureRepo) SaveReconciliationRun(_ context.Context, run domain.ReconciliationRun) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, run)
	return nil
}

func (r *reconciliationCaptureRepo) reconciliationRuns() []domain.ReconciliationRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]domain.ReconciliationRun(nil), r.runs...)
}

func waitForCapturedReconciliationRuns(t *testing.T, repo *reconciliationCaptureRepo, want int) []domain.ReconciliationRun {
	t.Helper()
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		runs := repo.reconciliationRuns()
		if len(runs) >= want {
			return runs
		}
		time.Sleep(10 * time.Millisecond)
	}
	runs := repo.reconciliationRuns()
	t.Fatalf("timed out waiting for %d reconciliation runs; got %d", want, len(runs))
	return nil
}

func enabledReconciler(repo *reconciliationCaptureRepo) *reconciliation.Service {
	cfg := config.DefaultReconciliationConfig()
	cfg.Enabled = true
	cfg.GoroutineTimeoutSeconds = 1
	return reconciliation.NewService(cfg, repo)
}

func TestGetPortfolioSnapshotReturnsVenueArray(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"s1"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{resp: adapter.PortfolioSnapshot{
		Exchange:         domain.ExchangeBinance,
		Environment:      domain.EnvironmentDemo,
		Market:           domain.MarketPerpetualFutures,
		TotalValue:       1000,
		WalletBalance:    900,
		AvailableBalance: 800,
		Balances: []adapter.BalanceEntry{
			{Asset: "USDT", WalletBalance: 900, AvailableBalance: 800, ValueUSDT: 900},
		},
		Positions: []adapter.PositionEntry{
			{Symbol: "ETHUSDT", PositionSide: "BOTH", Qty: 0.2, MarkPrice: 2000},
		},
		OnlineInfo: &domain.OnlinePortfolioInfo{
			Environment:      domain.EnvironmentDemo,
			WalletBalance:    900,
			AvailableBalance: 800,
			Futures: domain.FuturesWallet{
				MarginMode:       "cross",
				PositionMode:     "one_way",
				WalletBalance:    900,
				AvailableBalance: 800,
				MarginBalance:    940,
				RiskMetadata: []domain.FuturesRiskMetadata{{
					Symbol:               "ETHUSDT",
					ConfiguredLeverage:   20,
					ConfiguredMarginMode: "cross",
				}},
				Positions: []domain.FuturesPosition{{
					Symbol:        "ETHUSDT",
					PositionSide:  "BOTH",
					PositionQty:   0.2,
					EntryPrice:    1900,
					MarkPrice:     2000,
					Leverage:      20,
					MarginMode:    "cross",
					MarginType:    "cross",
					InitialMargin: 20,
				}},
			},
		},
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}, snapshotFactory{reader: reader})
	repo := &stubRepo{
		portfolio: domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo},
		venues: []domain.Venue{{
			VenueID:        venueID,
			UserID:         serviceTestUserID,
			PortfolioID:    &portfolioID,
			Exchange:       domain.ExchangeBinance,
			Environment:    domain.EnvironmentDemo,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			APIKey:         "k1",
			CredentialInfo: encrypted,
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
		}},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(mgr), WithExchangeRegistry(registry))

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{PortfolioId: portfolioID, UserId: serviceTestUserID})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() error = %v", err)
	}
	if got := len(resp.GetSnapshot().GetVenues()); got != 1 {
		t.Fatalf("len(venues) = %d, want 1", got)
	}
	venue := resp.GetSnapshot().GetVenues()[0]
	if venue.GetVenueId() != venueID || venue.GetExchange() != int32(domain.ExchangeBinance) || venue.GetBalances()[0].GetAsset() != "USDT" {
		t.Fatalf("venue snapshot = %+v", venue)
	}
	if venue.GetWallet() == nil || venue.GetWallet().GetFutures().GetPositions()[0].GetLeverage() != 20 {
		t.Fatalf("venue wallet futures = %+v, want full canonical futures wallet", venue.GetWallet().GetFutures())
	}
	if venue.GetPositions()[0].GetVenueId() != venueID || venue.GetWallet().GetFutures().GetPositions()[0].GetVenueId() != venueID {
		t.Fatalf("venue position attribution = adapter:%d wallet:%d, want %d",
			venue.GetPositions()[0].GetVenueId(), venue.GetWallet().GetFutures().GetPositions()[0].GetVenueId(), venueID)
	}
	if venue.GetWallet().GetFutures().GetRiskMetadata()[0].GetConfiguredLeverage() != 20 {
		t.Fatalf("venue wallet risk metadata = %+v, want leverage 20", venue.GetWallet().GetFutures().GetRiskMetadata())
	}
}

func TestGetPortfolioSnapshotHydratesPersistedTerminalCheckpointsForLiveVenue(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"s1"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{resp: adapter.PortfolioSnapshot{
		Exchange:         domain.ExchangeBinance,
		Environment:      domain.EnvironmentDemo,
		Market:           domain.MarketPerpetualFutures,
		TotalValue:       1000,
		WalletBalance:    999.96,
		AvailableBalance: 999.96,
		OnlineInfo: &domain.OnlinePortfolioInfo{
			Environment:      domain.EnvironmentDemo,
			TotalValue:       1000,
			WalletBalance:    999.96,
			AvailableBalance: 999.96,
			Futures: domain.FuturesWallet{OrderCheckpoints: []domain.FuturesOrderCheckpoint{
				{OrderID: "exchange-only", ExecutedQtyDecimal: "0.1", Terminal: true},
				{OrderID: "overlap", ExecutedQtyDecimal: "0.2", Terminal: false},
			}},
		},
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}, snapshotFactory{reader: reader})
	repo := &stubRepo{
		portfolio: domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo},
		venues: []domain.Venue{{
			VenueID: venueID, UserID: serviceTestUserID, PortfolioID: &portfolioID,
			Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
			Market: domain.MarketPerpetualFutures, Status: domain.VenueStatusActive,
			APIKey: "k1", CredentialInfo: encrypted,
			MarginMode: domain.MarginModeCross, PositionMode: domain.PositionModeOneWay,
		}},
		venueStates: map[int64]domain.OnlinePortfolioInfo{
			venueID: {
				PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
				Futures: domain.FuturesWallet{OrderCheckpoints: []domain.FuturesOrderCheckpoint{
					{OrderID: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
					{OrderID: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
				}},
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(mgr), WithExchangeRegistry(registry))

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() error = %v", err)
	}
	want := map[string]struct {
		qty      string
		terminal bool
	}{
		"exchange-only": {qty: "0.1", terminal: true},
		"local-newer":   {qty: "1", terminal: true},
		"overlap":       {qty: "0.4", terminal: true},
	}
	assertCheckpoints := func(label string, checkpoints []*portfoliov1.FuturesOrderCheckpoint) {
		t.Helper()
		if len(checkpoints) != len(want) {
			t.Fatalf("%s checkpoints = %+v, want %d entries", label, checkpoints, len(want))
		}
		for _, checkpoint := range checkpoints {
			expected, ok := want[checkpoint.GetOrderId()]
			if !ok || checkpoint.GetExecutedQtyDecimal() != expected.qty || checkpoint.GetTerminal() != expected.terminal {
				t.Fatalf("%s checkpoint = %+v, want %+v", label, checkpoint, expected)
			}
		}
	}
	assertCheckpoints("portfolio", resp.GetSnapshot().GetWallet().GetFutures().GetOrderCheckpoints())
	venues := resp.GetSnapshot().GetVenues()
	if len(venues) != 1 {
		t.Fatalf("venues = %d, want 1", len(venues))
	}
	assertCheckpoints("venue", venues[0].GetWallet().GetFutures().GetOrderCheckpoints())
}

func TestVenueSnapshotSpotMetadataAndExactBalancesArePreserved(t *testing.T) {
	got, err := toProtoVenueSnapshot(adapter.PortfolioSnapshot{
		VenueID:     88,
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketSpot,
		Balances: []adapter.BalanceEntry{{
			Asset:            "BTC",
			WalletBalance:    0.26,
			AvailableBalance: 0.25,
			Locked:           0.01,
			AvailableDecimal: "0.25000000",
			LockedDecimal:    "0.01000000",
			WalletDecimal:    "0.26000000",
		}},
		SpotSymbols: []adapter.SpotSymbolMetadata{{
			Symbol:              "BTCUSDT",
			Status:              "TRADING",
			BaseAsset:           "BTC",
			QuoteAsset:          "USDT",
			BaseAssetPrecision:  8,
			QuoteAssetPrecision: 8,
			SpotTradingAllowed:  true,
			PermissionSets:      [][]string{{"SPOT", "MARGIN"}},
			OrderTypes:          []string{"LIMIT", "MARKET"},
			Filters: []adapter.SymbolFilter{{
				FilterType: "LOT_SIZE",
				MinQty:     "0.00001000",
				StepSize:   "0.00001000",
			}},
			SnapshotTime: time.UnixMilli(1784000000000).UTC(),
		}},
		SpotAccount: &adapter.SpotAccountCapability{
			CanTrade:    true,
			AccountType: "SPOT",
			Permissions: []string{"SPOT"},
		},
		UpdatedAt: time.Unix(100, 0).UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}

	balance := got.GetBalances()[0]
	if balance.GetAvailableDecimal() != "0.25000000" || balance.GetLockedDecimal() != "0.01000000" || balance.GetWalletDecimal() != "0.26000000" {
		t.Fatalf("exact balance = %+v", balance)
	}
	metadata := got.GetSpotSymbols()[0]
	if metadata.GetSymbol() != "BTCUSDT" || metadata.GetBaseAsset() != "BTC" || metadata.GetQuoteAsset() != "USDT" || !metadata.GetSpotTradingAllowed() {
		t.Fatalf("spot metadata = %+v", metadata)
	}
	if got.GetSpotAccount().GetAccountType() != "SPOT" || !got.GetSpotAccount().GetCanTrade() {
		t.Fatalf("spot account capability = %+v", got.GetSpotAccount())
	}
	if len(metadata.GetPermissionSets()) != 1 || len(metadata.GetPermissionSets()[0].GetAlternatives()) != 2 {
		t.Fatalf("permission sets = %+v", metadata.GetPermissionSets())
	}
	if metadata.GetFilters()[0].GetStepSize() != "0.00001000" {
		t.Fatalf("filters = %+v", metadata.GetFilters())
	}
}

func TestGetPortfolioSnapshotForwardsRequiredSymbolsToVenueReader(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"s1"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{resp: adapter.PortfolioSnapshot{
		Exchange:         domain.ExchangeBinance,
		Environment:      domain.EnvironmentDemo,
		Market:           domain.MarketPerpetualFutures,
		WalletBalance:    1000,
		AvailableBalance: 1000,
		OnlineInfo: &domain.OnlinePortfolioInfo{
			Environment:      domain.EnvironmentDemo,
			WalletBalance:    1000,
			AvailableBalance: 1000,
		},
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}, snapshotFactory{reader: reader})
	repo := &stubRepo{
		portfolio: domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo},
		venues: []domain.Venue{{
			VenueID:        venueID,
			UserID:         serviceTestUserID,
			PortfolioID:    &portfolioID,
			Exchange:       domain.ExchangeBinance,
			Environment:    domain.EnvironmentDemo,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			APIKey:         "k1",
			CredentialInfo: encrypted,
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
		}},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(mgr), WithExchangeRegistry(registry))

	_, err = svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
		RequiredSymbols: []*portfoliov1.RequiredSymbol{{
			Exchange: int32(domain.ExchangeBinance),
			Market:   int32(domain.MarketPerpetualFutures),
			Symbol:   "ethusdt",
		}},
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() error = %v", err)
	}
	if len(reader.req.Symbols) != 1 || reader.req.Symbols[0] != "ETHUSDT" {
		t.Fatalf("reader symbols = %+v, want [ETHUSDT]", reader.req.Symbols)
	}
	if reader.req.MarginMode != "cross" || reader.req.PositionMode != "one_way" {
		t.Fatalf(
			"reader modes = %q/%q, want cross/one_way from venue facts",
			reader.req.MarginMode,
			reader.req.PositionMode,
		)
	}
}

func TestBacktestPortfolioSnapshotIncludesBoundSimulatedVenue(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
		},
		venues: []domain.Venue{{
			VenueID:     venueID,
			UserID:      serviceTestUserID,
			PortfolioID: &portfolioID,
			Exchange:    domain.ExchangeBinance,
			Environment: domain.EnvironmentBacktest,
			Market:      domain.MarketPerpetualFutures,
			Status:      domain.VenueStatusActive,
		}, {
			VenueID:     99,
			UserID:      serviceTestUserID,
			Exchange:    domain.ExchangeBinance,
			Environment: domain.EnvironmentBacktest,
			Market:      domain.MarketSpot,
			Status:      domain.VenueStatusActive,
		}},
		venueStates: map[int64]domain.OnlinePortfolioInfo{
			venueID: {
				PortfolioID:      portfolioID,
				Environment:      domain.EnvironmentBacktest,
				TotalValue:       1500,
				WalletBalance:    1000,
				AvailableBalance: 900,
				Futures: domain.FuturesWallet{
					WalletBalance:    1000,
					AvailableBalance: 900,
					MarginBalance:    1000,
				},
				Spot:      domain.SpotWallet{},
				UpdatedAt: time.Unix(100, 0).UTC(),
			},
			99: {
				Environment:      domain.EnvironmentBacktest,
				TotalValue:       999999,
				WalletBalance:    999999,
				AvailableBalance: 999999,
				Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
					Asset: "USDT", FreeDecimal: "999999", LockedDecimal: "0",
				}}},
				UpdatedAt: time.Unix(101, 0).UTC(),
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() error = %v", err)
	}
	venues := resp.GetSnapshot().GetVenues()
	if len(venues) != 1 {
		t.Fatalf("len(venues) = %d, want 1", len(venues))
	}
	if resp.GetSnapshot().GetTotalValue() != 1000 {
		t.Fatalf("portfolio total = %v, want only bound futures venue total 1000", resp.GetSnapshot().GetTotalValue())
	}
	venue := venues[0]
	if venue.GetVenueId() != venueID || venue.GetExchange() != int32(domain.ExchangeBinance) || venue.GetMarket() != int32(domain.MarketPerpetualFutures) {
		t.Fatalf("venue snapshot = %+v", venue)
	}
	if venue.GetWalletBalance() != 1000 || venue.GetAvailableBalance() != 900 {
		t.Fatalf("venue balances = wallet %v available %v, want 1000/900", venue.GetWalletBalance(), venue.GetAvailableBalance())
	}
	if venue.GetWallet() == nil || venue.GetWallet().GetEnvironment() != int32(domain.EnvironmentBacktest) {
		t.Fatalf("venue wallet = %+v, want backtest portfolio wallet state", venue.GetWallet())
	}
	if len(venue.GetWallet().GetSpot().GetAssets()) != 0 {
		t.Fatalf("futures venue snapshot must not carry spot wallet: %+v", venue.GetWallet().GetSpot())
	}
}

func TestBacktestPortfolioSnapshotUsesPersistedVenueWalletDefaults(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID:  portfolioID,
			UserID:       serviceTestUserID,
			Environment:  domain.EnvironmentBacktest,
			MarginMode:   "cross",
			PositionMode: "one_way",
		},
		venues: []domain.Venue{{
			VenueID:      venueID,
			UserID:       serviceTestUserID,
			PortfolioID:  &portfolioID,
			Exchange:     domain.ExchangeBinance,
			Environment:  domain.EnvironmentBacktest,
			Market:       domain.MarketPerpetualFutures,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
		venueStates: map[int64]domain.OnlinePortfolioInfo{
			venueID: {
				PortfolioID: portfolioID,
				Environment: domain.EnvironmentBacktest,
				Futures: domain.FuturesWallet{
					MarginMode:   "cross",
					PositionMode: "one_way",
				},
				UpdatedAt: time.Unix(100, 0).UTC(),
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() error = %v", err)
	}
	venues := resp.GetSnapshot().GetVenues()
	if len(venues) != 1 {
		t.Fatalf("len(venues) = %d, want 1", len(venues))
	}
	venue := venues[0]
	if venue.GetVenueId() != venueID || venue.GetWallet() == nil || venue.GetWallet().GetFutures() == nil {
		t.Fatalf("venue snapshot = %+v, want full futures wallet", venue)
	}
	futures := venue.GetWallet().GetFutures()
	if futures.GetMarginMode() != "cross" || futures.GetPositionMode() != "one_way" {
		t.Fatalf("venue futures modes = %q/%q, want cross/one_way", futures.GetMarginMode(), futures.GetPositionMode())
	}
	if venue.GetWalletBalance() != 0 || venue.GetAvailableBalance() != 0 || venue.GetTotalValue() != 0 {
		t.Fatalf("venue balances = total:%v wallet:%v available:%v, want zero defaults",
			venue.GetTotalValue(), venue.GetWalletBalance(), venue.GetAvailableBalance())
	}
}

func TestBacktestPortfolioSnapshotFailsWhenVenueWalletStateIsMissing(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
		},
		venues: []domain.Venue{{
			VenueID:      venueID,
			UserID:       serviceTestUserID,
			PortfolioID:  &portfolioID,
			Exchange:     domain.ExchangeBinance,
			Environment:  domain.EnvironmentBacktest,
			Market:       domain.MarketPerpetualFutures,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetPortfolioSnapshot() code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
}

func TestBacktestPortfolioSnapshotWithoutActiveVenueReturnsEmptySnapshot(t *testing.T) {
	portfolioID := int64(15)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() unexpected error: %v", err)
	}
	snapshot := resp.GetSnapshot()
	if snapshot.GetPortfolioId() != portfolioID || snapshot.GetUserId() != serviceTestUserID {
		t.Fatalf("snapshot ids = portfolio:%d user:%d", snapshot.GetPortfolioId(), snapshot.GetUserId())
	}
	if len(snapshot.GetVenues()) != 0 {
		t.Fatalf("venues len = %d, want 0", len(snapshot.GetVenues()))
	}
	if snapshot.GetWallet() == nil {
		t.Fatal("empty snapshot should still include portfolio-level wallet shell")
	}
}

func TestExchangePortfolioSnapshotWithoutActiveVenueReturnsEmptySnapshot(t *testing.T) {
	portfolioID := int64(16)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentDemo,
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetPortfolioSnapshot(context.Background(), &portfoliov1.GetPortfolioSnapshotRequest{
		PortfolioId: portfolioID,
		UserId:      serviceTestUserID,
	})
	if err != nil {
		t.Fatalf("GetPortfolioSnapshot() unexpected error: %v", err)
	}
	snapshot := resp.GetSnapshot()
	if snapshot.GetPortfolioId() != portfolioID || snapshot.GetWallet().GetEnvironment() != int32(domain.EnvironmentDemo) {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	if len(snapshot.GetVenues()) != 0 {
		t.Fatalf("venues len = %d, want 0", len(snapshot.GetVenues()))
	}
}

func TestGetVenueOnlineInfoBacktestReturnsPersistedVenueWalletState(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	repo := &stubRepo{
		portfolio: domain.Portfolio{
			PortfolioID: portfolioID,
			UserID:      serviceTestUserID,
			Environment: domain.EnvironmentBacktest,
		},
		venues: []domain.Venue{{
			VenueID:      venueID,
			UserID:       serviceTestUserID,
			PortfolioID:  &portfolioID,
			Exchange:     domain.ExchangeBinance,
			Environment:  domain.EnvironmentBacktest,
			Market:       domain.MarketPerpetualFutures,
			Status:       domain.VenueStatusActive,
			MarginMode:   domain.MarginModeCross,
			PositionMode: domain.PositionModeOneWay,
		}},
		venueStates: map[int64]domain.OnlinePortfolioInfo{
			venueID: {
				PortfolioID:      portfolioID,
				Environment:      domain.EnvironmentBacktest,
				TotalValue:       1200,
				WalletBalance:    1000,
				AvailableBalance: 900,
				Futures: domain.FuturesWallet{
					MarginMode:       "cross",
					PositionMode:     "one_way",
					WalletBalance:    1000,
					AvailableBalance: 900,
					MarginBalance:    1000,
				},
				UpdatedAt: time.Unix(100, 0).UTC(),
			},
		},
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId:  serviceTestUserID,
		VenueId: venueID,
	})
	if err != nil {
		t.Fatalf("GetVenueOnlineInfo() error = %v", err)
	}
	wallet := resp.GetWallet()
	if wallet.GetTotalValue() != 1200 || wallet.GetFutures().GetWalletBalance() != 1000 {
		t.Fatalf("wallet = %+v, want persisted venue wallet", wallet)
	}
}

func TestGetVenueOnlineInfoSpotUsesBoundOfficialAccountReader(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(188)
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"spot-secret"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{resp: adapter.PortfolioSnapshot{
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo,
		Market:      domain.MarketSpot,
		Balances: []adapter.BalanceEntry{
			{Asset: "USDT", AvailableDecimal: "100.01000000", LockedDecimal: "0.00000000", WalletDecimal: "100.01000000"},
			{Asset: "BTC", AvailableDecimal: "0.25000000", LockedDecimal: "0.01000000", WalletDecimal: "0.26000000"},
		},
		OnlineInfo: &domain.OnlinePortfolioInfo{
			PortfolioID: portfolioID,
			Environment: domain.EnvironmentDemo,
			Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
				{Asset: "USDT", FreeDecimal: "100.01000000", LockedDecimal: "0.00000000"},
				{Asset: "BTC", FreeDecimal: "0.25000000", LockedDecimal: "0.01000000"},
			}},
			TotalValue:       100.01,
			WalletBalance:    100.01,
			AvailableBalance: 100.01,
		},
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}, snapshotFactory{reader: reader})
	legacy := &failingOnlineInfoFetcher{err: errors.New("legacy aggregate route must not be called")}
	router := exchange.NewAdapterRouter(map[exchange.ExchangeTarget]exchange.OnlineInfoFetcher{
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}: legacy,
	}, nil)
	repo := &stubRepo{venues: []domain.Venue{{
		VenueID: venueID, UserID: serviceTestUserID, PortfolioID: &portfolioID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		Status: domain.VenueStatusActive, APIKey: "spot-key", CredentialInfo: encrypted,
	}}}
	svc := NewPortfolioGRPCService(repo, router, nil, nil, WithCredentialManager(mgr), WithExchangeRegistry(registry))

	resp, err := svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId: serviceTestUserID, VenueId: venueID,
	})
	if err != nil {
		t.Fatalf("GetVenueOnlineInfo() error = %v", err)
	}
	if legacy.calls != 0 {
		t.Fatalf("legacy aggregate reader calls = %d, want 0", legacy.calls)
	}
	if reader.calls != 1 || reader.req.VenueID != venueID || reader.req.Exchange != domain.ExchangeBinance || reader.req.Environment != domain.EnvironmentDemo || reader.req.Market != domain.MarketSpot {
		t.Fatalf("bound reader request = %+v calls=%d", reader.req, reader.calls)
	}
	if reader.req.Credential.Metadata["api_key"] != "spot-key" || reader.req.Credential.Metadata["api_secret"] != "spot-secret" {
		t.Fatalf("reader credential metadata was not request-scoped: %+v", reader.req.Credential.Metadata)
	}
	assets := resp.GetWallet().GetSpot().GetAssets()
	if len(assets) != 2 || assets[0].GetAsset() != "USDT" || assets[1].GetAsset() != "BTC" || assets[1].GetFreeDecimal() != "0.25000000" {
		t.Fatalf("canonical Spot wallet = %+v", assets)
	}
	for _, asset := range assets {
		if asset.GetAsset() == "BTCUSDT" {
			t.Fatalf("trading symbol leaked into wallet asset: %+v", asset)
		}
	}
}

func TestGetVenueOnlineInfoSpotRejectsInvalidCredentialBeforeReader(t *testing.T) {
	venueID := int64(189)
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
	}, snapshotFactory{reader: reader})
	repo := &stubRepo{venues: []domain.Venue{{
		VenueID: venueID, UserID: serviceTestUserID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		Status: domain.VenueStatusActive, APIKey: "spot-key", CredentialInfo: encrypted,
	}}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil, WithCredentialManager(mgr), WithExchangeRegistry(registry))

	_, err = svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId: serviceTestUserID, VenueId: venueID,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("status = %v, want FailedPrecondition; err=%v", status.Code(err), err)
	}
	if reader.calls != 0 {
		t.Fatalf("invalid credential reached account reader: %d calls", reader.calls)
	}
}

func TestGetVenueOnlineInfoRejectsWrongOwnerAndInactiveVenue(t *testing.T) {
	venueID := int64(190)
	repo := &stubRepo{venues: []domain.Venue{{
		VenueID: venueID, UserID: serviceTestUserID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		Status: domain.VenueStatusDisabled,
	}}}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	_, err := svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId: serviceTestUserID + 1, VenueId: venueID,
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("wrong owner status = %v, want NotFound", status.Code(err))
	}
	_, err = svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId: serviceTestUserID, VenueId: venueID,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("inactive status = %v, want FailedPrecondition", status.Code(err))
	}
}

func TestGetVenueOnlineInfoCredentialErrorReturnsFailedPrecondition(t *testing.T) {
	venueID := int64(89)
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"secret-1"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	fetcher := &failingOnlineInfoFetcher{
		err: errors.New(`futures portfolio (v3): binance API error 401: {"code":-2015,"msg":"Invalid API-key, IP, or permissions for action"}`),
	}
	router := exchange.NewAdapterRouter(map[exchange.ExchangeTarget]exchange.OnlineInfoFetcher{
		{Provider: exchange.ProviderBinance, Environment: exchange.EnvDemo}: fetcher,
	}, nil)
	repo := &stubRepo{
		venues: []domain.Venue{{
			VenueID:        venueID,
			UserID:         serviceTestUserID,
			Exchange:       domain.ExchangeBinance,
			Environment:    domain.EnvironmentDemo,
			Market:         domain.MarketPerpetualFutures,
			Status:         domain.VenueStatusActive,
			APIKey:         "bad-api-key",
			CredentialInfo: encrypted,
			MarginMode:     domain.MarginModeCross,
			PositionMode:   domain.PositionModeOneWay,
		}},
	}
	svc := NewPortfolioGRPCService(repo, router, nil, nil, WithCredentialManager(mgr))

	_, err = svc.GetVenueOnlineInfo(context.Background(), &portfoliov1.GetVenueOnlineInfoRequest{
		UserId:  serviceTestUserID,
		VenueId: venueID,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("status = %v, want FailedPrecondition; err=%v", status.Code(err), err)
	}
	msg := status.Convert(err).Message()
	if !strings.Contains(msg, "venue credential is invalid or lacks Binance futures account permission") {
		t.Fatalf("message = %q, want credential/permission guidance", msg)
	}
	if strings.Contains(msg, "Backend service is temporarily unavailable") {
		t.Fatalf("message should not use generic backend outage text: %q", msg)
	}
	if fetcher.calls != 1 {
		t.Fatalf("fetcher calls = %d, want 1", fetcher.calls)
	}
	if fetcher.portfolio.APISecret != "secret-1" || fetcher.portfolio.APIKey != "bad-api-key" {
		t.Fatalf("fetcher portfolio credentials = api_key=%q api_secret=%q", fetcher.portfolio.APIKey, fetcher.portfolio.APISecret)
	}
}

func TestUpdatePortfolioWalletStateDemoLaunchesReconciliation(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	sessionID := "sess-demo-reconcile"
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"s1"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{resp: adapter.PortfolioSnapshot{
		Exchange:         domain.ExchangeBinance,
		Environment:      domain.EnvironmentDemo,
		Market:           domain.MarketPerpetualFutures,
		TotalValue:       1300,
		WalletBalance:    1200,
		AvailableBalance: 1100,
		OnlineInfo: &domain.OnlinePortfolioInfo{
			Environment:      domain.EnvironmentDemo,
			TotalValue:       1300,
			WalletBalance:    1200,
			AvailableBalance: 1100,
			Futures: domain.FuturesWallet{
				MarginMode:       "cross",
				PositionMode:     "one_way",
				WalletBalance:    1200,
				AvailableBalance: 1100,
				MarginBalance:    1300,
				OrderCheckpoints: []domain.FuturesOrderCheckpoint{
					{OrderID: "exchange-only", ExecutedQtyDecimal: "0.1", Terminal: true},
					{OrderID: "overlap", ExecutedQtyDecimal: "0.2", Terminal: false},
				},
				Positions: []domain.FuturesPosition{{
					Symbol:       "ZECUSDT",
					PositionSide: "BOTH",
					PositionQty:  0.1,
					Qty:          0.1,
					EntryPrice:   360,
					MarkPrice:    361,
					MarginMode:   "cross",
					MarginType:   "cross",
				}},
			},
		},
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures}, snapshotFactory{reader: reader})
	baseRepo := newSessionStubRepo()
	baseRepo.portfolio = domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo}
	baseRepo.venues = []domain.Venue{{
		VenueID:        venueID,
		UserID:         serviceTestUserID,
		PortfolioID:    &portfolioID,
		Exchange:       domain.ExchangeBinance,
		Environment:    domain.EnvironmentDemo,
		Market:         domain.MarketPerpetualFutures,
		Status:         domain.VenueStatusActive,
		APIKey:         "k1",
		CredentialInfo: encrypted,
		MarginMode:     domain.MarginModeCross,
		PositionMode:   domain.PositionModeOneWay,
	}}
	baseRepo.sessions[sessionID] = domain.StrategySession{
		SessionID:   sessionID,
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		StrategyID:  43,
		Status:      "running",
	}
	repo := &reconciliationCaptureRepo{sessionStubRepo: baseRepo}
	svc := NewPortfolioGRPCService(
		repo,
		nil,
		nil,
		enabledReconciler(repo),
		WithCredentialManager(mgr),
		WithExchangeRegistry(registry),
	)

	resp, err := svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId:      portfolioID,
		UserId:           serviceTestUserID,
		TotalValue:       1000,
		WalletBalance:    900,
		AvailableBalance: 800,
		SnapshotReason:   int32(domain.SnapshotReasonOrderFill),
		StrategyId:       43,
		SessionId:        sessionID,
		Futures: &portfoliov1.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			WalletBalance:    900,
			AvailableBalance: 800,
			MarginBalance:    1000,
			OrderCheckpoints: []*portfoliov1.FuturesOrderCheckpoint{
				{OrderId: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
				{OrderId: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
			},
			Positions: []*portfoliov1.FuturesPosition{{
				Symbol:       "ZECUSDT",
				PositionSide: portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH,
				PositionQty:  0.1,
				Qty:          0.1,
				EntryPrice:   358,
				MarkPrice:    359,
				MarginMode:   "cross",
				MarginType:   "cross",
			}},
		},
	})
	if err != nil {
		t.Fatalf("UpdatePortfolioWalletState() error = %v", err)
	}
	if resp.GetWallet().GetTotalValue() != 1300 || repo.state.TotalValue != 1300 {
		t.Fatalf("wallet/state = %+v/%+v, want exchange-authoritative total 1300", resp.GetWallet(), repo.state)
	}
	if len(repo.venueStates) != 1 {
		t.Fatalf("venue wallet states len = %d, want 1", len(repo.venueStates))
	}
	venueState := repo.venueStates[venueID]
	if venueState.WalletBalance != 1200 || venueState.AvailableBalance != 1100 {
		t.Fatalf("venue wallet state = %+v, want exchange-authoritative wallet 1200/1100", venueState)
	}
	wantCheckpoints := []domain.FuturesOrderCheckpoint{
		{OrderID: "exchange-only", ExecutedQtyDecimal: "0.1", Terminal: true},
		{OrderID: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
	}
	if fmt.Sprint(venueState.Futures.OrderCheckpoints) != fmt.Sprint(wantCheckpoints) {
		t.Fatalf("persisted exchange/local checkpoints = %+v, want %+v", venueState.Futures.OrderCheckpoints, wantCheckpoints)
	}
	if fmt.Sprint(repo.state.Futures.OrderCheckpoints) != fmt.Sprint(wantCheckpoints) {
		t.Fatalf("portfolio exchange/local checkpoints = %+v, want %+v", repo.state.Futures.OrderCheckpoints, wantCheckpoints)
	}
	if len(repo.snapshotTimes) != 1 {
		t.Fatalf("snapshots written = %d, want 1", len(repo.snapshotTimes))
	}
	runs := waitForCapturedReconciliationRuns(t, repo, 1)
	run := runs[0]
	if run.SessionID != sessionID || run.RunType != domain.ReconciliationRunEvent {
		t.Fatalf("reconciliation run = %+v, want event run for session", run)
	}
	if run.LocalSnapshot.WalletBalance != 900 || run.ExchangeSnapshot.WalletBalance != 1200 {
		t.Fatalf("local/exchange wallet_balance = %v/%v, want 900/1200",
			run.LocalSnapshot.WalletBalance, run.ExchangeSnapshot.WalletBalance)
	}
	if len(run.VenueDiffs) != 1 {
		t.Fatalf("venue_diffs len = %d, want 1", len(run.VenueDiffs))
	}
	venueDiff := run.VenueDiffs[0]
	if venueDiff.VenueID != venueID {
		t.Fatalf("venue_diff venue_id = %d, want %d", venueDiff.VenueID, venueID)
	}
	if venueDiff.LocalSnapshot.WalletBalance != 900 || venueDiff.ExchangeSnapshot.WalletBalance != 1200 {
		t.Fatalf("venue local/exchange wallet_balance = %v/%v, want 900/1200",
			venueDiff.LocalSnapshot.WalletBalance, venueDiff.ExchangeSnapshot.WalletBalance)
	}
}

func TestUpdatePortfolioWalletStatePeriodicSpotUsesRepairCoordinator(t *testing.T) {
	portfolioID := int64(16)
	venueID := int64(89)
	sessionID := "sess-demo-spot-periodic"
	mgr := testPortfolioCredentialManager(t)
	encrypted, err := mgr.Encrypt(`{"api_secret":"spot-secret"}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	reader := &snapshotReader{resp: adapter.PortfolioSnapshot{
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		OnlineInfo: &domain.OnlinePortfolioInfo{
			PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
			Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
				{Asset: "USDT", FreeDecimal: "500.00000000", LockedDecimal: "0.00000000"},
				{Asset: "BTC", FreeDecimal: "0.01000000", LockedDecimal: "0.00000000"},
			}},
		},
	}}
	registry := adapter.NewRegistry()
	registry.Register(adapter.ImplementationRoute{Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot}, snapshotFactory{reader: reader})
	repo := newSessionStubRepo()
	repo.portfolio = domain.Portfolio{PortfolioID: portfolioID, UserID: serviceTestUserID, Environment: domain.EnvironmentDemo}
	repo.venues = []domain.Venue{{
		VenueID: venueID, UserID: serviceTestUserID, PortfolioID: &portfolioID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		Status: domain.VenueStatusActive, APIKey: "spot-key", CredentialInfo: encrypted,
	}}
	repo.sessions[sessionID] = domain.StrategySession{
		SessionID: sessionID, PortfolioID: portfolioID, UserID: serviceTestUserID, StrategyID: 44, Status: "running",
	}
	coordinator := &spotRepairCoordinatorCapture{}
	svc := NewPortfolioGRPCService(
		repo, nil, nil, nil,
		WithCredentialManager(mgr), WithExchangeRegistry(registry), WithSpotRepairCoordinator(coordinator),
	)

	_, err = svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId: portfolioID, UserId: serviceTestUserID, StrategyId: 44, SessionId: sessionID,
		SnapshotReason: int32(domain.SnapshotReasonPeriodicSample),
		Spot: &portfoliov1.SpotWallet{Assets: []*portfoliov1.SpotAsset{
			{Asset: "USDT", FreeDecimal: "499.00000000", LockedDecimal: "0.00000000"},
			{Asset: "BTC", FreeDecimal: "0.01000000", LockedDecimal: "0.00000000"},
		}},
	})
	if err != nil {
		t.Fatalf("UpdatePortfolioWalletState: %v", err)
	}
	if len(coordinator.reqs) != 1 {
		t.Fatalf("Spot repair calls = %d, want 1", len(coordinator.reqs))
	}
	req := coordinator.reqs[0]
	if req.RunID == "" || req.PortfolioID != portfolioID || req.VenueID != venueID || req.UserID != serviceTestUserID ||
		req.SessionID != sessionID || req.StrategyID != 44 || req.RepairSource != reconciliation.SpotRepairSourcePeriodic ||
		req.Exchange != domain.ExchangeBinance || req.Environment != domain.EnvironmentDemo || req.Market != domain.MarketSpot {
		t.Fatalf("periodic Spot repair request = %+v", req)
	}
}

func TestUpdatePortfolioWalletStatePersistsBacktestVenueAndSnapshot(t *testing.T) {
	portfolioID := int64(15)
	venueID := int64(88)
	repo := newSessionStubRepo()
	repo.portfolio = domain.Portfolio{
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		Environment: domain.EnvironmentBacktest,
	}
	repo.venues = []domain.Venue{{
		VenueID:      venueID,
		UserID:       serviceTestUserID,
		PortfolioID:  &portfolioID,
		Exchange:     domain.ExchangeBinance,
		Environment:  domain.EnvironmentBacktest,
		Market:       domain.MarketPerpetualFutures,
		Status:       domain.VenueStatusActive,
		MarginMode:   domain.MarginModeCross,
		PositionMode: domain.PositionModeOneWay,
	}}
	repo.sessions["sess-wallet-sync"] = domain.StrategySession{
		SessionID:   "sess-wallet-sync",
		PortfolioID: portfolioID,
		UserID:      serviceTestUserID,
		StrategyID:  43,
		Status:      "running",
	}
	svc := NewPortfolioGRPCService(repo, nil, nil, nil)

	resp, err := svc.UpdatePortfolioWalletState(context.Background(), &portfoliov1.UpdatePortfolioWalletStateRequest{
		PortfolioId:      portfolioID,
		UserId:           serviceTestUserID,
		TotalValue:       1234.5,
		WalletBalance:    1200,
		AvailableBalance: 1100,
		SnapshotReason:   int32(domain.SnapshotReasonOrderFill),
		StrategyId:       43,
		SessionId:        "sess-wallet-sync",
		Futures: &portfoliov1.FuturesWallet{
			MarginMode:       "cross",
			PositionMode:     "one_way",
			WalletBalance:    1200,
			AvailableBalance: 1100,
			MarginBalance:    1234.5,
			Positions: []*portfoliov1.FuturesPosition{{
				Symbol:       "ZECUSDT",
				PositionSide: portfoliov1.FuturesPositionSide_FUTURES_POSITION_SIDE_BOTH,
				PositionQty:  0.1,
				Qty:          0.1,
				EntryPrice:   582.85,
				MarkPrice:    590,
				MarginMode:   "cross",
				MarginType:   "cross",
			}},
		},
	})
	if err != nil {
		t.Fatalf("UpdatePortfolioWalletState() error = %v", err)
	}
	if resp.GetWallet().GetTotalValue() != 1234.5 {
		t.Fatalf("wallet total_value = %v, want 1234.5", resp.GetWallet().GetTotalValue())
	}
	venueState := repo.venueStates[venueID]
	if venueState.TotalValue != 1234.5 ||
		venueState.WalletBalance != 1200 ||
		venueState.Futures.Positions[0].Symbol != "ZECUSDT" {
		t.Fatalf("venue wallet state = %+v, want pushed futures wallet", venueState)
	}
	if repo.state.TotalValue != 1234.5 {
		t.Fatalf("portfolio state = %+v, want pushed wallet aggregate", repo.state)
	}
	if len(repo.snapshotTimes) != 1 {
		t.Fatalf("snapshots written = %d, want 1", len(repo.snapshotTimes))
	}
}
