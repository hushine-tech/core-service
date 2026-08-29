package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
)

type incomeTestFixture struct {
	repo        *TimescaleRepository
	ctx         context.Context
	userID      int64
	portfolioID int64
	venueID     int64
	sessionID   string
	strategyID  int64
	startedAt   time.Time
}

func newIncomeTestFixture(t *testing.T, marginMode domain.MarginMode, withWallet bool) incomeTestFixture {
	return newIncomeTestFixtureForEnvironment(t, marginMode, withWallet, domain.EnvironmentDemo)
}

func newIncomeTestFixtureForEnvironment(
	t *testing.T,
	marginMode domain.MarginMode,
	withWallet bool,
	environment domain.Environment,
) incomeTestFixture {
	t.Helper()
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("income-%d", time.Now().UnixNano()),
		Description: "venue income repository integration test",
		Environment: environment,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create income test Portfolio: %v", err)
	}
	apiKey := fmt.Sprintf("income-demo-api-key-%d", user.ID)
	credentialInfo := "test-credential"
	credentialKeyVersion := "v1"
	credentialFingerprint := fmt.Sprintf("income-fingerprint-%d", time.Now().UnixNano())
	if environment == domain.EnvironmentBacktest {
		apiKey = fmt.Sprintf("sim_btv_%032x", time.Now().UnixNano())
		credentialInfo = ""
		credentialKeyVersion = "synthetic"
		credentialFingerprint = ""
	}
	venue, err := repo.CreateVenue(ctx, domain.Venue{
		UserID:                user.ID,
		PortfolioID:           &portfolioID,
		Exchange:              domain.ExchangeBinance,
		Market:                domain.MarketPerpetualFutures,
		Environment:           environment,
		Status:                domain.VenueStatusActive,
		DisplayName:           fmt.Sprintf("income-venue-%d", time.Now().UnixNano()),
		APIKey:                apiKey,
		CredentialInfo:        credentialInfo,
		CredentialKeyVersion:  credentialKeyVersion,
		CredentialFingerprint: credentialFingerprint,
		MarginMode:            marginMode,
		PositionMode:          domain.PositionModeHedge,
	})
	if err != nil {
		t.Fatalf("create income test Venue: %v", err)
	}

	startedAt := time.Date(2026, 8, 26, 2, 0, 0, 0, time.UTC)
	sessionID := fmt.Sprintf("income-session-%d", time.Now().UnixNano())
	strategyID := int64(77)
	session := domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		StrategyID:     strategyID,
		Environment:    environment,
		Status:         "running",
		Interval:       "1m",
		RuntimeID:      fmt.Sprintf("income-runtime-%d", time.Now().UnixNano()),
		RuntimeSource:  "hosted",
		RuntimeName:    "income-test-runtime",
		SessionType:    environment.String(),
		RuntimeVersion: "test",
		StartedAt:      startedAt,
	}
	if environment == domain.EnvironmentBacktest {
		startTimeMS := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
		endTimeMS := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli()
		session.StartTimeMs = &startTimeMS
		session.EndTimeMs = &endTimeMS
	}
	if err := repo.SaveSession(ctx, session); err != nil {
		t.Fatalf("save income test Session: %v", err)
	}

	wallet := incomeTestWallet(marginMode, 0)
	for index := range wallet.Positions {
		wallet.Positions[index].VenueID = venue.VenueID
	}
	if err := repo.UpdatePortfolioState(ctx, domain.OnlinePortfolioInfo{
		PortfolioID:      portfolioID,
		Environment:      environment,
		Futures:          wallet,
		TotalValue:       100,
		WalletBalance:    100,
		AvailableBalance: 100,
	}); err != nil {
		t.Fatalf("seed Portfolio wallet state: %v", err)
	}
	if withWallet {
		if err := repo.UpsertVenueWalletState(ctx, venue, domain.OnlinePortfolioInfo{
			PortfolioID:      portfolioID,
			Environment:      environment,
			Futures:          wallet,
			TotalValue:       100,
			WalletBalance:    100,
			AvailableBalance: 100,
		}); err != nil {
			t.Fatalf("seed Venue wallet state: %v", err)
		}
	}

	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolio_snapshots WHERE portfolio_id = $1`, portfolioID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE portfolio_id = $1`, portfolioID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM venue_wallet_states WHERE venue_id = $1`, venue.VenueID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM venues WHERE venue_id = $1`, venue.VenueID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})
	return incomeTestFixture{
		repo:        repo,
		ctx:         ctx,
		userID:      user.ID,
		portfolioID: portfolioID,
		venueID:     venue.VenueID,
		sessionID:   sessionID,
		strategyID:  strategyID,
		startedAt:   startedAt,
	}
}

func incomeTestWallet(marginMode domain.MarginMode, cursor int64) domain.FuturesWallet {
	mode := "cross"
	if marginMode == domain.MarginModeIsolated {
		mode = "isolated"
	}
	return domain.FuturesWallet{
		MarginMode:               mode,
		PositionMode:             "hedge",
		WalletBalance:            100,
		AvailableBalance:         100,
		MarginBalance:            100,
		TotalMarginBalance:       100,
		TotalCrossWalletBalance:  100,
		LastAppliedIncomeEntryID: cursor,
		Positions: []domain.FuturesPosition{
			{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: mode, MarginType: mode, IsolatedWallet: 50},
			{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: mode, MarginType: mode, IsolatedWallet: 60},
		},
	}
}

func seedIncomeWallet(t *testing.T, f incomeTestFixture, wallet domain.FuturesWallet) {
	t.Helper()
	venue, err := f.repo.GetVenue(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatalf("get Income test Venue: %v", err)
	}
	state := domain.OnlinePortfolioInfo{
		PortfolioID:      f.portfolioID,
		Environment:      domain.EnvironmentDemo,
		Futures:          wallet,
		TotalValue:       wallet.WalletBalance,
		WalletBalance:    wallet.WalletBalance,
		AvailableBalance: wallet.AvailableBalance,
	}
	if err := f.repo.UpdatePortfolioState(f.ctx, state); err != nil {
		t.Fatalf("seed Income Portfolio wallet: %v", err)
	}
	venueWallet := wallet
	venueWallet.Positions = nil
	for _, item := range wallet.Positions {
		if item.VenueID == f.venueID {
			venueWallet.Positions = append(venueWallet.Positions, item)
		}
	}
	state.Futures = venueWallet
	if err := f.repo.UpsertVenueWalletState(f.ctx, venue, state); err != nil {
		t.Fatalf("seed Income Venue wallet: %v", err)
	}
}

func TestIncomeFixturesUseUniqueDemoCredentials(t *testing.T) {
	first := newIncomeTestFixture(t, domain.MarginModeCross, false)
	second := newIncomeTestFixture(t, domain.MarginModeCross, false)
	firstVenue, err := first.repo.GetVenue(first.ctx, first.venueID, first.userID)
	if err != nil {
		t.Fatal(err)
	}
	secondVenue, err := second.repo.GetVenue(second.ctx, second.venueID, second.userID)
	if err != nil {
		t.Fatal(err)
	}
	if firstVenue.APIKey == secondVenue.APIKey {
		t.Fatalf("income fixture API keys are shared: %q", firstVenue.APIKey)
	}
}

func TestUpsertVenueWalletStateMonotonicallyMergesOrderCheckpoints(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	venue, err := f.repo.GetVenue(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatal(err)
	}
	local := incomeTestWallet(domain.MarginModeCross, 0)
	local.OrderCheckpoints = []domain.FuturesOrderCheckpoint{
		{OrderID: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
	}
	if err := f.repo.UpsertVenueWalletState(f.ctx, venue, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: local,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatal(err)
	}
	staleExchange := incomeTestWallet(domain.MarginModeCross, 0)
	staleExchange.OrderCheckpoints = []domain.FuturesOrderCheckpoint{
		{OrderID: "exchange-only", ExecutedQtyDecimal: "0.3", Terminal: false},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.2", Terminal: false},
	}
	if err := f.repo.UpsertVenueWalletState(f.ctx, venue, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: staleExchange,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatal(err)
	}
	stored, err := f.repo.GetVenueWalletState(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatal(err)
	}
	want := []domain.FuturesOrderCheckpoint{
		{OrderID: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
		{OrderID: "exchange-only", ExecutedQtyDecimal: "0.3", Terminal: false},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
	}
	if fmt.Sprint(stored.Futures.OrderCheckpoints) != fmt.Sprint(want) {
		t.Fatalf("stored checkpoints = %+v, want %+v", stored.Futures.OrderCheckpoints, want)
	}
}

func TestUpdatePortfolioStateMonotonicallyMergesOrderCheckpointsAcrossConcurrentStaleWriter(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)

	blocker, err := f.repo.db.BeginTx(f.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback() }()
	var blockerPID int
	if err := blocker.QueryRowContext(f.ctx, `SELECT pg_backend_pid()`).Scan(&blockerPID); err != nil {
		t.Fatal(err)
	}
	var lockedPortfolioID int64
	if err := blocker.QueryRowContext(f.ctx, `
		SELECT portfolio_id FROM portfolios WHERE portfolio_id=$1 FOR UPDATE`,
		f.portfolioID,
	).Scan(&lockedPortfolioID); err != nil {
		t.Fatal(err)
	}

	write := func(checkpoints []domain.FuturesOrderCheckpoint) <-chan error {
		done := make(chan error, 1)
		go func() {
			wallet := incomeTestWallet(domain.MarginModeCross, 0)
			wallet.OrderCheckpoints = checkpoints
			done <- f.repo.UpdatePortfolioState(f.ctx, domain.OnlinePortfolioInfo{
				PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
				TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
			})
		}()
		return done
	}

	newerDone := write([]domain.FuturesOrderCheckpoint{
		{OrderID: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
	})
	waitForBlockedPortfolioWriters(t, f.repo.db, blockerPID, 1)
	staleDone := write([]domain.FuturesOrderCheckpoint{
		{OrderID: "exchange-only", ExecutedQtyDecimal: "0.3", Terminal: false},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.2", Terminal: false},
	})
	waitForBlockedPortfolioWriters(t, f.repo.db, blockerPID, 2)
	if err := blocker.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-newerDone; err != nil {
		t.Fatal(err)
	}
	if err := <-staleDone; err != nil {
		t.Fatal(err)
	}

	stored, err := f.repo.GetPortfolioState(f.ctx, f.portfolioID)
	if err != nil {
		t.Fatal(err)
	}
	want := []domain.FuturesOrderCheckpoint{
		{OrderID: "local-newer", ExecutedQtyDecimal: "1", Terminal: true},
		{OrderID: "exchange-only", ExecutedQtyDecimal: "0.3", Terminal: false},
		{OrderID: "overlap", ExecutedQtyDecimal: "0.4", Terminal: true},
	}
	if fmt.Sprint(stored.Futures.OrderCheckpoints) != fmt.Sprint(want) {
		t.Fatalf("stored aggregate checkpoints = %+v, want %+v", stored.Futures.OrderCheckpoints, want)
	}
}

func waitForBlockedPortfolioWriters(t *testing.T, db *sql.DB, blockerPID, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var blocked int
		err := db.QueryRow(`
			SELECT COUNT(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> $1
			  AND cardinality(pg_blocking_pids(pid)) > 0`, blockerPID).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d blocked Portfolio writers", want)
}

func (f incomeTestFixture) request(status income.EntryStatus, settlementKey, externalID, applied string) income.ApplyRequest {
	exchangeAmount := applied
	return income.ApplyRequest{
		Entry: income.Entry{
			SessionID:                  f.sessionID,
			VenueID:                    f.venueID,
			IncomeType:                 "FUNDING_FEE",
			Source:                     income.SourceExchange,
			ExternalTransactionID:      externalID,
			SettlementKey:              settlementKey,
			Symbol:                     "BTCUSDT",
			Asset:                      "USDT",
			OccurredAt:                 f.startedAt.Add(time.Minute),
			CalculatedAmountDecimal:    applied,
			ExchangeAmountDecimal:      &exchangeAmount,
			AppliedAmountDecimal:       applied,
			ReconciliationDeltaDecimal: "0",
			CalculationDetails:         []byte(`[{"symbol":"BTCUSDT","position_side":"LONG"}]`),
			RawPayload:                 []byte(`{"tranId":"test"}`),
			Status:                     status,
		},
		WalletLegs: []income.WalletApplicationLeg{{
			Symbol:        "BTCUSDT",
			PositionSide:  "LONG",
			MarginMode:    "cross",
			AmountDecimal: applied,
		}},
	}
}

func (f incomeTestFixture) backtestRequest(fundingTime time.Time, settlementKey, applied string) income.ApplyRequest {
	request := f.request(income.EntryCalculated, settlementKey, "", applied)
	request.Entry.Source = income.SourceBacktest
	request.Entry.ExternalTransactionID = ""
	request.Entry.ExchangeAmountDecimal = nil
	request.Entry.OccurredAt = fundingTime.UTC()
	request.UserID = f.userID
	request.Route = adapter.Route{
		VenueID:     f.venueID,
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	}
	return request
}

func TestBacktestIncomeHistoricalMarketTimeAppliesOnceThroughExactSessionVenue(t *testing.T) {
	f := newIncomeTestFixtureForEnvironment(t, domain.MarginModeCross, true, domain.EnvironmentBacktest)
	fundingTime := time.Date(2024, 1, 1, 8, 0, 0, 123000000, time.UTC)

	owner, err := f.repo.FindBacktestSessionVenue(f.ctx, f.userID, f.sessionID, adapter.Route{
		VenueID:     f.venueID,
		Exchange:    domain.ExchangeBinance,
		Environment: domain.EnvironmentBacktest,
		Market:      domain.MarketPerpetualFutures,
	}, fundingTime)
	if err != nil {
		t.Fatalf("find exact historical Backtest owner: %v", err)
	}
	if owner.SessionID != f.sessionID || owner.UserID != f.userID || owner.VenueID != f.venueID {
		t.Fatalf("historical Backtest owner = %+v", owner)
	}

	request := f.backtestRequest(fundingTime, "historical-backtest", "0.125000000000000001")
	first, firstOutcome, err := f.repo.UpsertAndApply(f.ctx, request)
	if err != nil {
		t.Fatalf("apply historical Backtest Income: %v", err)
	}
	second, secondOutcome, err := f.repo.UpsertAndApply(f.ctx, request)
	if err != nil {
		t.Fatalf("repeat historical Backtest Income: %v", err)
	}
	if first.IncomeEntryID <= 0 || second.IncomeEntryID != first.IncomeEntryID || !firstOutcome.Applied || secondOutcome.Applied {
		t.Fatalf("Backtest repeat = first:%+v/%+v second:%+v/%+v", first, firstOutcome, second, secondOutcome)
	}
	assertIncomeExactBalance(t, f, "100.125000000000000001")
	assertIncomeRowCount(t, f, 1)
	assertIncomeHistoricalSnapshotCount(t, f, 1)
}

func TestBacktestIncomeRejectsInvalidExactOwnershipBeforeWalletMutation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(incomeTestFixture, *income.ApplyRequest)
	}{
		{
			name: "before declared start",
			mutate: func(_ incomeTestFixture, request *income.ApplyRequest) {
				request.Entry.OccurredAt = time.Date(2023, 12, 31, 23, 59, 59, 999000000, time.UTC)
			},
		},
		{
			name: "at declared end",
			mutate: func(_ incomeTestFixture, request *income.ApplyRequest) {
				request.Entry.OccurredAt = time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
			},
		},
		{
			name: "non-running Session",
			mutate: func(f incomeTestFixture, _ *income.ApplyRequest) {
				if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET status = 6 WHERE session_id = $1`, f.sessionID); err != nil {
					t.Fatalf("stop Backtest Session: %v", err)
				}
			},
		},
		{
			name: "wrong authenticated user",
			mutate: func(_ incomeTestFixture, request *income.ApplyRequest) {
				request.UserID++
			},
		},
		{
			name: "Session owner differs from captured Venue owner",
			mutate: func(f incomeTestFixture, _ *income.ApplyRequest) {
				otherUser := createNotificationTestUser(t, f.ctx, f.repo)
				if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET user_id = $1 WHERE session_id = $2`, otherUser.ID, f.sessionID); err != nil {
					t.Fatalf("change authoritative Backtest Session owner: %v", err)
				}
			},
		},
		{
			name: "wrong exchange route",
			mutate: func(_ incomeTestFixture, request *income.ApplyRequest) {
				request.Route.Exchange = domain.ExchangeOKX
			},
		},
		{
			name: "Spot route",
			mutate: func(_ incomeTestFixture, request *income.ApplyRequest) {
				request.Route.Market = domain.MarketSpot
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newIncomeTestFixtureForEnvironment(t, domain.MarginModeCross, true, domain.EnvironmentBacktest)
			request := f.backtestRequest(time.Date(2024, 1, 1, 8, 0, 0, 0, time.UTC), "invalid-backtest-owner", "1")
			test.mutate(f, &request)

			if _, _, err := f.repo.UpsertAndApply(f.ctx, request); err == nil {
				t.Fatal("invalid Backtest ownership was accepted")
			}
			assertIncomeExactBalance(t, f, "100.000000000000000000")
			assertIncomeRowCount(t, f, 0)
			assertIncomeHistoricalSnapshotCount(t, f, 0)
		})
	}
}

func TestBacktestIncomeRejectsMutatedWalletLegShapeBeforeMutation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*income.ApplyRequest)
	}{
		{
			name: "leg symbol differs from Income symbol",
			mutate: func(request *income.ApplyRequest) {
				request.WalletLegs[0].Symbol = "ETHUSDT"
			},
		},
		{
			name: "leg position side differs from locked hedge mode",
			mutate: func(request *income.ApplyRequest) {
				request.WalletLegs[0].PositionSide = "BOTH"
			},
		},
		{
			name: "leg margin mode differs from locked Venue",
			mutate: func(request *income.ApplyRequest) {
				request.WalletLegs[0].MarginMode = "isolated"
			},
		},
		{
			name: "duplicate leg",
			mutate: func(request *income.ApplyRequest) {
				request.WalletLegs = append(request.WalletLegs, income.WalletApplicationLeg{
					Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", AmountDecimal: "0",
				})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newIncomeTestFixtureForEnvironment(t, domain.MarginModeCross, true, domain.EnvironmentBacktest)
			request := f.backtestRequest(
				time.Date(2024, 1, 1, 8, 0, 0, 0, time.UTC),
				"mutated-wallet-leg-shape",
				"0.125",
			)
			test.mutate(&request)

			if _, _, err := f.repo.UpsertAndApply(f.ctx, request); err == nil {
				t.Fatal("mutated Backtest wallet-leg shape was accepted")
			}
			assertIncomeExactBalance(t, f, "100.000000000000000000")
			assertIncomeRowCount(t, f, 0)
			assertIncomeHistoricalSnapshotCount(t, f, 0)
		})
	}
}

func TestListFundingReconciliationCandidatesIncludesActiveGraceAndExpiredPendingRoutes(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	now := f.startedAt.Add(48 * time.Hour)

	candidates, err := f.repo.ListFundingReconciliationCandidates(f.ctx, now, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	candidate, found := reconciliationCandidateForSession(candidates, f.sessionID)
	if !found || candidate.Route.VenueID != f.venueID || candidate.PendingCount != 0 {
		t.Fatalf("active candidates = %+v", candidates)
	}
	if candidate.Route.Market != domain.MarketPerpetualFutures || candidate.Route.Environment != domain.EnvironmentDemo {
		t.Fatalf("active candidate route = %+v", candidate.Route)
	}

	completedAt := now.Add(-23 * time.Hour)
	if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET status = 6, completed_at = $1 WHERE session_id = $2`, completedAt, f.sessionID); err != nil {
		t.Fatal(err)
	}
	candidates, err = f.repo.ListFundingReconciliationCandidates(f.ctx, now, 24*time.Hour)
	candidate, found = reconciliationCandidateForSession(candidates, f.sessionID)
	if err != nil || !found || candidate.CompletedAt == nil {
		t.Fatalf("grace candidates = %+v, err=%v", candidates, err)
	}

	completedAt = now.Add(-25 * time.Hour)
	if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET completed_at = $1 WHERE session_id = $2`, completedAt, f.sessionID); err != nil {
		t.Fatal(err)
	}
	candidates, err = f.repo.ListFundingReconciliationCandidates(f.ctx, now, 24*time.Hour)
	_, found = reconciliationCandidateForSession(candidates, f.sessionID)
	if err != nil || found {
		t.Fatalf("expired candidates = %+v, err=%v", candidates, err)
	}

	pending := f.request(income.EntryPendingActual, "expired-pending", "", "-0.1")
	pending.Entry.ExchangeAmountDecimal = nil
	pending.Entry.AppliedAmountDecimal = "0"
	pending.Entry.ReconciliationDeltaDecimal = "0.1"
	pending.WalletLegs = nil
	if _, _, err := f.repo.UpsertAndApply(f.ctx, pending); err != nil {
		t.Fatal(err)
	}
	candidates, err = f.repo.ListFundingReconciliationCandidates(f.ctx, now, 24*time.Hour)
	candidate, found = reconciliationCandidateForSession(candidates, f.sessionID)
	if err != nil || !found || candidate.PendingCount != 1 ||
		len(candidate.PendingSettlementKeys) != 1 || candidate.PendingSettlementKeys[0] != "expired-pending" {
		t.Fatalf("expired pending candidates = %+v, err=%v", candidates, err)
	}
}

func reconciliationCandidateForSession(candidates []income.ReconciliationCandidate, sessionID string) (income.ReconciliationCandidate, bool) {
	for _, candidate := range candidates {
		if candidate.SessionID == sessionID {
			return candidate, true
		}
	}
	return income.ReconciliationCandidate{}, false
}

func TestFundingProjectionSnapshotReadsExactSessionStartState(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	venue, err := f.repo.GetVenue(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatal(err)
	}
	wallet := incomeTestWallet(domain.MarginModeCross, 0)
	wallet.PositionMode = "one_way"
	wallet.Positions = []domain.FuturesPosition{{
		Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross",
		PositionQty: 0.1, SignedQtyDecimal: "0.100000000000000001",
	}}
	if err := f.repo.UpsertVenueWalletState(f.ctx, venue, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatal(err)
	}
	venueState, err := f.repo.GetVenueWalletState(f.ctx, f.venueID, f.userID)
	if err != nil || len(venueState.Futures.Positions) != 1 || venueState.Futures.Positions[0].VenueID != f.venueID {
		t.Fatalf("stored venue position attribution = %+v, err=%v", venueState.Futures.Positions, err)
	}
	wallet.Positions[0].VenueID = f.venueID
	if err := f.repo.UpdatePortfolioState(f.ctx, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatal(err)
	}
	snapshotAt := f.startedAt.Add(time.Second)
	if err := f.repo.SaveSnapshot(f.ctx, f.portfolioID, domain.SnapshotReasonStrategyStart, f.strategyID, f.sessionID, snapshotAt); err != nil {
		t.Fatal(err)
	}
	snapshot, err := f.repo.FundingProjectionSnapshot(f.ctx, income.ReconciliationCandidate{
		SessionID: f.sessionID, PortfolioID: f.portfolioID, UserID: f.userID,
		Route: adapter.Route{VenueID: f.venueID, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !snapshot.UpdatedAt.Equal(snapshotAt) || len(snapshot.Futures.Positions) != 1 ||
		snapshot.Futures.Positions[0].SignedQtyDecimal != "0.100000000000000001" || snapshot.Futures.Positions[0].VenueID != f.venueID {
		t.Fatalf("Funding projection snapshot = %+v", snapshot)
	}
}

func TestFundingProjectionSnapshotSupportsTwoAttributedFuturesVenues(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	second, err := f.repo.CreateVenue(f.ctx, domain.Venue{
		UserID: f.userID, PortfolioID: &f.portfolioID, Exchange: domain.ExchangeOKX,
		Market: domain.MarketPerpetualFutures, Environment: domain.EnvironmentDemo, Status: domain.VenueStatusActive,
		DisplayName: fmt.Sprintf("income-second-venue-%d", time.Now().UnixNano()), APIKey: "second-key",
		CredentialInfo: "second-credential", CredentialKeyVersion: "v1",
		CredentialFingerprint: fmt.Sprintf("income-second-fingerprint-%d", time.Now().UnixNano()),
		MarginMode:            domain.MarginModeCross, PositionMode: domain.PositionModeOneWay,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.repo.db.ExecContext(context.Background(), `DELETE FROM venue_wallet_states WHERE venue_id = $1`, second.VenueID)
		_, _ = f.repo.db.ExecContext(context.Background(), `DELETE FROM venues WHERE venue_id = $1`, second.VenueID)
	})
	if err := f.repo.SaveSessionVenues(f.ctx, f.sessionID, []domain.Venue{second}); err != nil {
		t.Fatal(err)
	}
	wallet := incomeTestWallet(domain.MarginModeCross, 0)
	wallet.PositionMode = "one_way"
	wallet.Positions = []domain.FuturesPosition{
		{VenueID: f.venueID, Symbol: "BTCUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "1"},
		{VenueID: second.VenueID, Symbol: "ETHUSDT", PositionSide: "BOTH", MarginMode: "cross", SignedQtyDecimal: "2"},
	}
	if err := f.repo.UpdatePortfolioState(f.ctx, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 200, WalletBalance: 200, AvailableBalance: 200,
	}); err != nil {
		t.Fatal(err)
	}
	snapshotAt := f.startedAt.Add(time.Second)
	if err := f.repo.SaveSnapshot(f.ctx, f.portfolioID, domain.SnapshotReasonStrategyStart, f.strategyID, f.sessionID, snapshotAt); err != nil {
		t.Fatal(err)
	}
	snapshot, err := f.repo.FundingProjectionSnapshot(f.ctx, income.ReconciliationCandidate{
		SessionID: f.sessionID, PortfolioID: f.portfolioID, UserID: f.userID,
		Route: adapter.Route{VenueID: f.venueID, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Futures.Positions) != 2 || snapshot.Futures.Positions[0].VenueID == snapshot.Futures.Positions[1].VenueID {
		t.Fatalf("multi-Venue projection snapshot = %+v", snapshot.Futures.Positions)
	}
}

func TestIncomePendingToConfirmedAppliesExactlyOnce(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	pending := f.request(income.EntryPendingActual, "settlement-pending-confirmed", "", "-0.123456789012345678")
	pending.Entry.ExchangeAmountDecimal = nil
	pending.Entry.AppliedAmountDecimal = "0"
	pending.Entry.ReconciliationDeltaDecimal = "0.123456789012345678"
	pending.WalletLegs = nil

	entry, outcome, err := f.repo.UpsertAndApply(f.ctx, pending)
	if err != nil {
		t.Fatalf("insert pending Income: %v", err)
	}
	if entry.Status != income.EntryPendingActual || !outcome.Created || outcome.Applied {
		t.Fatalf("pending result = entry:%+v outcome:%+v", entry, outcome)
	}
	assertIncomeExactBalance(t, f, "100.000000000000000000")
	assertIncomeHistoricalSnapshotCount(t, f, 0)

	confirmed := f.request(income.EntryConfirmed, pending.Entry.SettlementKey, "tran-pending-confirmed", "-0.123456789012345678")
	entry, outcome, err = f.repo.UpsertAndApply(f.ctx, confirmed)
	if err != nil {
		t.Fatalf("confirm pending Income: %v", err)
	}
	if entry.Status != income.EntryConfirmed || entry.ExternalTransactionID != "tran-pending-confirmed" || !outcome.Transitioned || !outcome.Applied {
		t.Fatalf("confirmed result = entry:%+v outcome:%+v", entry, outcome)
	}
	assertIncomeExactBalance(t, f, "99.876543210987654322")
	wantCursor := fmt.Sprintf("%d", entry.IncomeEntryID)
	assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeSnapshotNumber(t, f, "portfolios", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeHistoricalSnapshot(
		t, f, confirmed.Entry.OccurredAt, domain.SnapshotReasonIncomeApplied,
		"99.876543210987654322", wantCursor,
	)

	_, outcome, err = f.repo.UpsertAndApply(f.ctx, confirmed)
	if err != nil {
		t.Fatalf("duplicate confirmed Income: %v", err)
	}
	if outcome.Applied || outcome.Created || outcome.Transitioned {
		t.Fatalf("duplicate outcome = %+v, want no wallet effect", outcome)
	}
	assertIncomeExactBalance(t, f, "99.876543210987654322")
	assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeSnapshotNumber(t, f, "portfolios", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeRowCount(t, f, 1)
	assertIncomeHistoricalSnapshotCount(t, f, 1)
}

func TestIncomeApplyCannotMoveDurableCursorBackward(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	venue, err := f.repo.GetVenue(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatalf("get cursor test Venue: %v", err)
	}
	const existingCursor = int64(1_000_000_000)
	wallet := incomeTestWallet(domain.MarginModeCross, existingCursor)
	if err := f.repo.UpsertVenueWalletState(f.ctx, venue, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatalf("seed higher Venue cursor: %v", err)
	}
	if err := f.repo.UpdatePortfolioState(f.ctx, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatalf("seed higher Portfolio cursor: %v", err)
	}

	entry, outcome, err := f.repo.UpsertAndApply(
		f.ctx,
		f.request(income.EntryConfirmed, "lower-than-durable-cursor", "lower-than-durable-cursor-tran", "1.25"),
	)
	if err != nil {
		t.Fatalf("apply Income below durable cursor: %v", err)
	}
	if !outcome.Applied || entry.IncomeEntryID <= 0 || entry.IncomeEntryID >= existingCursor {
		t.Fatalf("lower-cursor Income result = entry:%+v outcome:%+v", entry, outcome)
	}
	assertIncomeExactBalance(t, f, "101.250000000000000000")
	assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", "1000000000")
	assertIncomeSnapshotNumber(t, f, "portfolios", "{futures,last_applied_income_entry_id}", "1000000000")
}

func TestUpdateIncomeWalletAggregateRejectsNonpositiveIncomeEntryIDBeforeMutation(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	tx, err := f.repo.db.BeginTx(f.ctx, nil)
	if err != nil {
		t.Fatalf("begin invalid cursor transaction: %v", err)
	}
	defer tx.Rollback() //nolint:errcheck

	err = updateIncomeWalletAggregate(
		f.ctx, tx, "venue_wallet_states", "venue_id", f.venueID,
		"1", "1", 0,
	)
	if err == nil || !strings.Contains(err.Error(), "income_entry_id must be positive") {
		t.Fatalf("nonpositive cursor error = %v", err)
	}
	assertIncomeExactBalance(t, f, "100.000000000000000000")
	venueState, readErr := f.repo.GetVenueWalletState(f.ctx, f.venueID, f.userID)
	if readErr != nil {
		t.Fatalf("read Venue state after rejected cursor: %v", readErr)
	}
	if venueState.Futures.LastAppliedIncomeEntryID != 0 {
		t.Fatalf("Venue cursor after rejected update = %d, want 0", venueState.Futures.LastAppliedIncomeEntryID)
	}
}

func TestIncomeHistoricalSnapshotFailureRollsBackEveryAtomicWrite(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	venue, err := f.repo.GetVenue(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatalf("get rollback test Venue: %v", err)
	}
	wallet := incomeTestWallet(domain.MarginModeCross, 8)
	if err := f.repo.UpsertVenueWalletState(f.ctx, venue, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatalf("seed rollback Venue cursor: %v", err)
	}
	if err := f.repo.UpdatePortfolioState(f.ctx, domain.OnlinePortfolioInfo{
		PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}); err != nil {
		t.Fatalf("seed rollback Portfolio cursor: %v", err)
	}
	venueSnapshotBefore := incomeSnapshotJSONText(t, f, "venue_wallet_states")
	portfolioSnapshotBefore := incomeSnapshotJSONText(t, f, "portfolios")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	functionName := "fail_income_snapshot_" + suffix
	triggerName := "fail_income_snapshot_trigger_" + suffix
	createFailureFunction := fmt.Sprintf(`
		CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.wallet_balance = 104.25::numeric(38,18)
			   AND (NEW.snapshot_json #>> '{futures,wallet_balance}')::numeric(38,18) = 104.25::numeric(38,18) THEN
				RAISE EXCEPTION 'forced Task 5 historical snapshot failure after aggregate writes';
			END IF;
			RETURN NEW;
		END
		$$`, pq.QuoteIdentifier(functionName))
	if _, err := f.repo.db.ExecContext(f.ctx, createFailureFunction); err != nil {
		t.Fatalf("create snapshot failure function: %v", err)
	}
	createFailureTrigger := fmt.Sprintf(`
		CREATE TRIGGER %s
		AFTER INSERT ON portfolio_snapshots
		FOR EACH ROW
		WHEN (NEW.session_id = %s)
		EXECUTE FUNCTION %s()`,
		pq.QuoteIdentifier(triggerName), pq.QuoteLiteral(f.sessionID), pq.QuoteIdentifier(functionName))
	if _, err := f.repo.db.ExecContext(f.ctx, createFailureTrigger); err != nil {
		t.Fatalf("create snapshot failure trigger: %v", err)
	}
	t.Cleanup(func() {
		_, _ = f.repo.db.ExecContext(context.Background(), fmt.Sprintf(
			`DROP TRIGGER IF EXISTS %s ON portfolio_snapshots`, pq.QuoteIdentifier(triggerName)))
		_, _ = f.repo.db.ExecContext(context.Background(), fmt.Sprintf(
			`DROP FUNCTION IF EXISTS %s()`, pq.QuoteIdentifier(functionName)))
	})

	req := f.request(income.EntryConfirmed, "late-snapshot-failure", "late-snapshot-failure-tran", "4.25")
	if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err == nil {
		t.Fatal("Income apply succeeded despite forced late historical snapshot failure")
	}
	assertIncomeRowCount(t, f, 0)
	assertIncomeExactBalance(t, f, "100.000000000000000000")
	assertIncomeHistoricalSnapshotCount(t, f, 0)
	if got := incomeSnapshotJSONText(t, f, "venue_wallet_states"); got != venueSnapshotBefore {
		t.Fatalf("Venue current snapshot changed after rollback:\n got %s\nwant %s", got, venueSnapshotBefore)
	}
	if got := incomeSnapshotJSONText(t, f, "portfolios"); got != portfolioSnapshotBefore {
		t.Fatalf("Portfolio current snapshot changed after rollback:\n got %s\nwant %s", got, portfolioSnapshotBefore)
	}
	venueState, err := f.repo.GetVenueWalletState(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatalf("read rolled back Venue cursor: %v", err)
	}
	portfolioState, err := f.repo.GetPortfolioState(f.ctx, f.portfolioID)
	if err != nil {
		t.Fatalf("read rolled back Portfolio cursor: %v", err)
	}
	if venueState.Futures.LastAppliedIncomeEntryID != 8 || portfolioState.Futures.LastAppliedIncomeEntryID != 8 {
		t.Fatalf("cursors after rollback = Venue:%d Portfolio:%d, want 8/8",
			venueState.Futures.LastAppliedIncomeEntryID, portfolioState.Futures.LastAppliedIncomeEntryID)
	}
}

func TestIncomeRejectsInvalidAuthoritativeFinalCombinationsBeforeMutation(t *testing.T) {
	tests := []struct {
		name   string
		status income.EntryStatus
		mutate func(*income.ApplyRequest)
	}{
		{
			name:   "Exchange calculated",
			status: income.EntryCalculated,
		},
		{
			name:   "Exchange confirmed blank transaction ID",
			status: income.EntryConfirmed,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.ExternalTransactionID = " \t"
			},
		},
		{
			name:   "Exchange confirmed missing exchange amount",
			status: income.EntryConfirmed,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.ExchangeAmountDecimal = nil
			},
		},
		{
			name:   "Exchange confirmed applied and exchange mismatch",
			status: income.EntryConfirmed,
			mutate: func(req *income.ApplyRequest) {
				exchangeAmount := "1.000000000000000002"
				req.Entry.ExchangeAmountDecimal = &exchangeAmount
			},
		},
		{
			name:   "Backtest pending actual",
			status: income.EntryPendingActual,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.Source = income.SourceBacktest
				req.Entry.ExternalTransactionID = ""
				req.Entry.ExchangeAmountDecimal = nil
				req.Entry.AppliedAmountDecimal = "0"
				req.WalletLegs = nil
			},
		},
		{
			name:   "Backtest confirmed",
			status: income.EntryConfirmed,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.Source = income.SourceBacktest
			},
		},
		{
			name:   "Backtest calculated with transaction ID",
			status: income.EntryCalculated,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.Source = income.SourceBacktest
				req.Entry.ExchangeAmountDecimal = nil
			},
		},
		{
			name:   "Backtest calculated with exchange amount",
			status: income.EntryCalculated,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.Source = income.SourceBacktest
				req.Entry.ExternalTransactionID = ""
			},
		},
		{
			name:   "Backtest calculated applied and calculated mismatch",
			status: income.EntryCalculated,
			mutate: func(req *income.ApplyRequest) {
				req.Entry.Source = income.SourceBacktest
				req.Entry.ExternalTransactionID = ""
				req.Entry.ExchangeAmountDecimal = nil
				req.Entry.CalculatedAmountDecimal = "1.000000000000000002"
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newIncomeTestFixture(t, domain.MarginModeCross, true)
			req := f.request(test.status, "invalid-authoritative-final", "invalid-authoritative-final-tran", "1.000000000000000001")
			if test.mutate != nil {
				test.mutate(&req)
			}

			if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err == nil {
				t.Error("invalid authoritative final combination was accepted")
			}
			assertIncomeRowCount(t, f, 0)
			assertIncomeExactBalance(t, f, "100.000000000000000000")
			assertIncomeHistoricalSnapshotCount(t, f, 0)
		})
	}
}

func TestIncomeRESTConfirmedBeforeWSPendingIsNoOp(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	confirmed := f.request(income.EntryConfirmed, "settlement-rest-first", "tran-rest-first", "-1.25")
	entry, _, err := f.repo.UpsertAndApply(f.ctx, confirmed)
	if err != nil {
		t.Fatalf("insert REST confirmed Income: %v", err)
	}
	wantCursor := fmt.Sprintf("%d", entry.IncomeEntryID)
	assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeSnapshotNumber(t, f, "portfolios", "{futures,last_applied_income_entry_id}", wantCursor)

	pending := f.request(income.EntryPendingActual, confirmed.Entry.SettlementKey, "", "0")
	pending.Entry.ExchangeAmountDecimal = nil
	pending.WalletLegs = nil
	got, outcome, err := f.repo.UpsertAndApply(f.ctx, pending)
	if err != nil {
		t.Fatalf("merge late WS pending Income: %v", err)
	}
	if got.IncomeEntryID != entry.IncomeEntryID || got.Status != income.EntryConfirmed || outcome.Applied || outcome.Transitioned {
		t.Fatalf("late pending result = entry:%+v outcome:%+v, want unchanged confirmed row", got, outcome)
	}
	assertIncomeExactBalance(t, f, "98.750000000000000000")
	assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeSnapshotNumber(t, f, "portfolios", "{futures,last_applied_income_entry_id}", wantCursor)
	assertIncomeRowCount(t, f, 1)
}

func TestIncomeDuplicateExternalTransactionAppliesOnce(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	req := f.request(income.EntryConfirmed, "settlement-tran-id", "duplicate-tran-id", "2.5")
	if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
		t.Fatalf("insert Income: %v", err)
	}
	if _, outcome, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
		t.Fatalf("duplicate external transaction: %v", err)
	} else if outcome.Applied {
		t.Fatal("duplicate external transaction applied twice")
	}
	assertIncomeExactBalance(t, f, "102.500000000000000000")
	assertIncomeRowCount(t, f, 1)
}

func TestIncomeDuplicateSettlementKeyAppliesOnce(t *testing.T) {
	f := newIncomeTestFixtureForEnvironment(t, domain.MarginModeCross, true, domain.EnvironmentBacktest)
	req := f.backtestRequest(
		time.Date(2024, 1, 1, 8, 0, 0, 0, time.UTC),
		"duplicate-settlement-key",
		"0.333333333333333333",
	)
	if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
		t.Fatalf("insert calculated Income: %v", err)
	}
	if _, outcome, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
		t.Fatalf("duplicate settlement key: %v", err)
	} else if outcome.Applied {
		t.Fatal("duplicate settlement key applied twice")
	}
	assertIncomeExactBalance(t, f, "100.333333333333333333")
	assertIncomeRowCount(t, f, 1)
}

func TestIncomeExternalAndSettlementKeysOnDifferentRowsConflictAndRollback(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	for _, identity := range []struct {
		settlement string
		external   string
	}{{"conflict-settlement-a", "conflict-tran-a"}, {"conflict-settlement-b", "conflict-tran-b"}} {
		req := f.request(income.EntryPendingActual, identity.settlement, identity.external, "0")
		req.Entry.ExchangeAmountDecimal = nil
		req.WalletLegs = nil
		if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
			t.Fatalf("seed pending Income %s: %v", identity.settlement, err)
		}
	}

	conflict := f.request(income.EntryConfirmed, "conflict-settlement-b", "conflict-tran-a", "9")
	_, _, err := f.repo.UpsertAndApply(f.ctx, conflict)
	var keyConflict *income.KeyConflictError
	if !errors.As(err, &keyConflict) {
		t.Fatalf("conflicting independent keys error = %v, want *income.KeyConflictError", err)
	}
	assertIncomeExactBalance(t, f, "100.000000000000000000")
	assertIncomeRowCount(t, f, 2)
}

func TestIncomeConcurrentConfirmationsHaveOneRowAndWalletEffect(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	req := f.request(income.EntryConfirmed, "concurrent-settlement", "concurrent-tran", "3.000000000000000001")

	start := make(chan struct{})
	results := make(chan income.ApplyOutcome, 2)
	errs := make(chan error, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	for range 2 {
		go func() {
			ready.Done()
			<-start
			_, outcome, err := f.repo.UpsertAndApply(f.ctx, req)
			results <- outcome
			errs <- err
		}()
	}
	ready.Wait()
	close(start)

	applied := 0
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent confirmation: %v", err)
		}
		if (<-results).Applied {
			applied++
		}
	}
	if applied != 1 {
		t.Fatalf("concurrent applied outcomes = %d, want exactly 1", applied)
	}
	assertIncomeExactBalance(t, f, "103.000000000000000001")
	assertIncomeRowCount(t, f, 1)
}

func TestSessionAtOccurrenceUsesHalfOpenBoundary(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	completedAt := f.startedAt.Add(5 * time.Minute)
	if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET status = 6, completed_at = $1 WHERE session_id = $2`, completedAt, f.sessionID); err != nil {
		t.Fatalf("close Session: %v", err)
	}

	atStart, err := f.repo.FindSessionVenueAt(f.ctx, f.venueID, f.startedAt)
	if err != nil {
		t.Fatalf("find Session at started_at: %v", err)
	}
	if atStart.SessionID != f.sessionID {
		t.Fatalf("Session at started_at = %q, want %q", atStart.SessionID, f.sessionID)
	}
	_, err = f.repo.FindSessionVenueAt(f.ctx, f.venueID, completedAt)
	var offline *income.OfflineError
	if !errors.As(err, &offline) {
		t.Fatalf("Session at completed_at error = %v, want *income.OfflineError", err)
	}
}

func TestSessionAtOccurrenceSelectsOriginalSequentialVenueSession(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	boundary := f.startedAt.Add(10 * time.Minute)
	if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET status = 6, completed_at = $1 WHERE session_id = $2`, boundary, f.sessionID); err != nil {
		t.Fatalf("close original Session: %v", err)
	}
	secondSessionID := fmt.Sprintf("income-session-second-%d", time.Now().UnixNano())
	if err := f.repo.SaveSession(f.ctx, domain.StrategySession{
		SessionID: secondSessionID, PortfolioID: f.portfolioID, UserID: f.userID,
		Environment: domain.EnvironmentDemo, Status: "running", Interval: "1m",
		RuntimeID: fmt.Sprintf("income-runtime-second-%d", time.Now().UnixNano()), RuntimeSource: "hosted",
		RuntimeName: "income-second-runtime", SessionType: "demo", RuntimeVersion: "test", StartedAt: boundary,
	}); err != nil {
		t.Fatalf("save sequential Session: %v", err)
	}

	got, err := f.repo.FindSessionVenueAt(f.ctx, f.venueID, boundary.Add(-time.Second))
	if err != nil {
		t.Fatalf("find original Session for late Income: %v", err)
	}
	if got.SessionID != f.sessionID {
		t.Fatalf("late Income Session = %q, want original %q (new Session %q)", got.SessionID, f.sessionID, secondSessionID)
	}
}

func TestSessionAtOccurrenceOverlappingMatchesFailClosed(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	overlappingSessionID := fmt.Sprintf("income-session-overlap-%d", time.Now().UnixNano())
	completedAt := f.startedAt.Add(20 * time.Minute)
	if err := f.repo.SaveSession(f.ctx, domain.StrategySession{
		SessionID: overlappingSessionID, PortfolioID: f.portfolioID, UserID: f.userID,
		Environment: domain.EnvironmentDemo, Status: "finished", Interval: "1m",
		RuntimeID: fmt.Sprintf("income-runtime-overlap-%d", time.Now().UnixNano()), RuntimeSource: "hosted",
		RuntimeName: "income-overlap-runtime", SessionType: "demo", RuntimeVersion: "test",
		StartedAt: f.startedAt.Add(-time.Minute), CompletedAt: &completedAt,
	}); err != nil {
		t.Fatalf("save overlapping Session: %v", err)
	}

	_, err := f.repo.FindSessionVenueAt(f.ctx, f.venueID, f.startedAt.Add(time.Minute))
	var integrity *income.IntegrityError
	if !errors.As(err, &integrity) {
		t.Fatalf("overlapping Session error = %v, want *income.IntegrityError", err)
	}
}

func TestIncomeWithoutMatchingSessionIsOfflineAndWritesNothing(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	completedAt := f.startedAt.Add(30 * time.Second)
	if _, err := f.repo.db.ExecContext(f.ctx, `UPDATE strategy_sessions SET status = 6, completed_at = $1 WHERE session_id = $2`, completedAt, f.sessionID); err != nil {
		t.Fatalf("close Session: %v", err)
	}
	req := f.request(income.EntryConfirmed, "offline-settlement", "offline-tran", "7")
	req.Entry.OccurredAt = completedAt

	_, _, err := f.repo.UpsertAndApply(f.ctx, req)
	var offline *income.OfflineError
	if !errors.As(err, &offline) {
		t.Fatalf("offline Income error = %v, want *income.OfflineError", err)
	}
	assertIncomeExactBalance(t, f, "100.000000000000000000")
	assertIncomeRowCount(t, f, 0)
}

func TestIncomeWalletWriteFailureRollsBackEntryAndPortfolioAggregate(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, false)
	req := f.request(income.EntryConfirmed, "wallet-failure-settlement", "wallet-failure-tran", "4.25")
	if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err == nil {
		t.Fatal("Income apply without Venue wallet succeeded")
	}
	assertIncomeExactPortfolioBalance(t, f, "100.000000000000000000")
	assertIncomeRowCount(t, f, 0)
}

func TestIncomeCrossAggregateAndIsolatedLegAttribution(t *testing.T) {
	t.Run("Cross-only updates total and available cash by the Cross allocation", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeCross, true)
		req := f.request(income.EntryConfirmed, "cross-attribution", "cross-attribution-tran", "0.300000000000000003")
		req.WalletLegs = []income.WalletApplicationLeg{
			{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "cross", AmountDecimal: "0.100000000000000001"},
			{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", AmountDecimal: "0.200000000000000002"},
		}
		if _, outcome, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
			t.Fatalf("apply Cross Income: %v", err)
		} else if !outcome.Applied {
			t.Fatal("Cross Income was not applied")
		}
		assertIncomeCashPartition(
			t, f,
			"100.300000000000000003",
			"100.300000000000000003",
			"100.300000000000000003",
		)
	})

	t.Run("Isolated-only leaves Cross available cash unchanged", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeIsolated, true)
		wallet := incomeTestWallet(domain.MarginModeIsolated, 0)
		wallet.WalletBalance = 100
		wallet.AvailableBalance = 0
		wallet.MarginBalance = 100
		wallet.TotalMarginBalance = 100
		wallet.TotalCrossWalletBalance = 0
		wallet.Positions[0].VenueID = f.venueID
		wallet.Positions[0].IsolatedWallet = 50
		wallet.Positions[1].VenueID = f.venueID
		wallet.Positions[1].IsolatedWallet = 50
		seedIncomeWallet(t, f, wallet)
		req := f.request(income.EntryConfirmed, "isolated-attribution", "isolated-attribution-tran", "-0.125000000000000001")
		req.WalletLegs = []income.WalletApplicationLeg{{
			Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "isolated", AmountDecimal: "-0.125000000000000001",
		}}
		if _, outcome, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
			t.Fatalf("apply Isolated Income: %v", err)
		} else if !outcome.Applied {
			t.Fatal("Isolated Income was not applied")
		}
		assertIncomeCashPartition(
			t, f,
			"99.874999999999999999",
			"0.000000000000000000",
			"0.000000000000000000",
		)
		assertIncomePositionWallet(t, f, "LONG", "49.874999999999999999")
		assertIncomePositionWallet(t, f, "SHORT", "50.000000000000000000")
	})

	t.Run("mixed allocations update available cash by only the Cross amount", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeCross, true)
		wallet := incomeTestWallet(domain.MarginModeCross, 0)
		wallet.WalletBalance = 100
		wallet.AvailableBalance = 90
		wallet.MarginBalance = 100
		wallet.TotalMarginBalance = 100
		wallet.TotalCrossWalletBalance = 90
		wallet.Positions[0].VenueID = f.venueID
		wallet.Positions[0].MarginMode = "isolated"
		wallet.Positions[0].MarginType = "isolated"
		wallet.Positions[0].IsolatedWallet = 10
		wallet.Positions[1].VenueID = f.venueID
		wallet.Positions[1].IsolatedWallet = 0
		seedIncomeWallet(t, f, wallet)

		req := f.request(income.EntryConfirmed, "mixed-attribution", "mixed-attribution-tran", "1.000000000000000000")
		req.WalletLegs = []income.WalletApplicationLeg{
			{Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "isolated", AmountDecimal: "-0.250000000000000000"},
			{Symbol: "BTCUSDT", PositionSide: "SHORT", MarginMode: "cross", AmountDecimal: "1.250000000000000000"},
		}
		if _, outcome, err := f.repo.UpsertAndApply(f.ctx, req); err != nil {
			t.Fatalf("apply mixed Income: %v", err)
		} else if !outcome.Applied {
			t.Fatal("mixed Income was not applied")
		}
		assertIncomeCashPartition(
			t, f,
			"101.000000000000000000",
			"91.250000000000000000",
			"91.250000000000000000",
		)
		assertIncomePositionWallet(t, f, "LONG", "9.750000000000000000")
	})

	t.Run("aggregate and allocations mismatch rolls back", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeCross, true)
		req := f.request(income.EntryConfirmed, "aggregate-mismatch", "aggregate-mismatch-tran", "1")
		req.WalletLegs[0].AmountDecimal = "0.5"
		if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err == nil ||
			!strings.Contains(err.Error(), "do not sum") {
			t.Fatalf("aggregate mismatch error = %v", err)
		}
		assertIncomeCashPartition(
			t, f,
			"100.000000000000000000",
			"100.000000000000000000",
			"100.000000000000000000",
		)
		assertIncomeRowCount(t, f, 0)
	})

	t.Run("missing explicit Cross cash rolls back", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeCross, true)
		for _, target := range []struct {
			table string
			where string
			id    int64
		}{
			{table: "venue_wallet_states", where: "venue_id", id: f.venueID},
			{table: "portfolios", where: "portfolio_id", id: f.portfolioID},
		} {
			query := fmt.Sprintf(`UPDATE %s SET snapshot_json = snapshot_json #- '{futures,total_cross_wallet_balance}' WHERE %s = $1`, target.table, target.where)
			if _, err := f.repo.db.ExecContext(f.ctx, query, target.id); err != nil {
				t.Fatalf("remove %s Cross cash: %v", target.table, err)
			}
		}
		req := f.request(income.EntryConfirmed, "missing-cross", "missing-cross-tran", "1")
		if _, _, err := f.repo.UpsertAndApply(f.ctx, req); err == nil {
			t.Fatal("Income with missing Cross cash was accepted")
		}
		assertIncomeRowCount(t, f, 0)
		assertIncomeExactBalance(t, f, "100.000000000000000000")
	})
}

func TestIncomeIsolatedLegRequiresOneExactVenueModeSymbolSideMatch(t *testing.T) {
	isolatedRequest := func(f incomeTestFixture, key string) income.ApplyRequest {
		req := f.request(income.EntryConfirmed, key, key+"-tran", "1")
		req.WalletLegs = []income.WalletApplicationLeg{{
			Symbol: "BTCUSDT", PositionSide: "LONG", MarginMode: "isolated", AmountDecimal: "1",
		}}
		return req
	}
	position := func(venueID int64, marginMode string, isolatedWallet float64) domain.FuturesPosition {
		return domain.FuturesPosition{
			VenueID: venueID, Symbol: "BTCUSDT", PositionSide: "LONG",
			MarginMode: marginMode, MarginType: marginMode, IsolatedWallet: isolatedWallet,
		}
	}
	wallet := func(cross float64, positions ...domain.FuturesPosition) domain.FuturesWallet {
		return domain.FuturesWallet{
			PositionMode: "hedge", WalletBalance: 100, AvailableBalance: cross,
			MarginBalance: 100, TotalMarginBalance: 100,
			TotalCrossWalletBalance: cross, Positions: positions,
		}
	}

	t.Run("same symbol and side on another Venue does not make the exact leg ambiguous", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeIsolated, true)
		otherVenueID := f.venueID + 1_000_000
		seedIncomeWallet(t, f, wallet(0,
			position(f.venueID, "isolated", 40),
			position(otherVenueID, "isolated", 60),
		))

		if _, outcome, err := f.repo.UpsertAndApply(f.ctx, isolatedRequest(f, "exact-venue")); err != nil {
			t.Fatalf("apply exact-Venue isolated Income: %v", err)
		} else if !outcome.Applied {
			t.Fatal("exact-Venue isolated Income was not applied")
		}
		assertIncomePositionWalletForRoute(t, f, f.venueID, "isolated", "41.000000000000000000")
		assertIncomePositionWalletForRoute(t, f, otherVenueID, "isolated", "60.000000000000000000")
	})

	t.Run("Cross leg with the same Venue symbol and side is not an isolated match", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeIsolated, true)
		seedIncomeWallet(t, f, wallet(60,
			position(f.venueID, "isolated", 40),
			position(f.venueID, "cross", 0),
		))

		if _, outcome, err := f.repo.UpsertAndApply(f.ctx, isolatedRequest(f, "exact-mode")); err != nil {
			t.Fatalf("apply exact-mode isolated Income: %v", err)
		} else if !outcome.Applied {
			t.Fatal("exact-mode isolated Income was not applied")
		}
		assertIncomePositionWalletForRoute(t, f, f.venueID, "isolated", "41.000000000000000000")
		assertIncomePositionWalletForRoute(t, f, f.venueID, "cross", "0.000000000000000000")
	})

	t.Run("wrong Venue match rolls back every write", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeIsolated, true)
		otherVenueID := f.venueID + 1_000_000
		seedIncomeWallet(t, f, wallet(0, position(otherVenueID, "isolated", 100)))
		if _, err := f.repo.db.ExecContext(f.ctx, `
			UPDATE venue_wallet_states AS venue
			SET snapshot_json = jsonb_set(
				venue.snapshot_json,
				'{futures,positions}',
				portfolio.snapshot_json #> '{futures,positions}',
				true
			)
			FROM portfolios AS portfolio
			WHERE venue.venue_id = $1 AND portfolio.portfolio_id = $2`,
			f.venueID, f.portfolioID,
		); err != nil {
			t.Fatalf("install wrong-Venue controlled snapshot: %v", err)
		}

		if _, _, err := f.repo.UpsertAndApply(f.ctx, isolatedRequest(f, "wrong-venue")); err == nil {
			t.Fatal("wrong-Venue isolated Income was accepted")
		}
		assertIncomeCashPartition(t, f,
			"100.000000000000000000",
			"0.000000000000000000",
			"0.000000000000000000",
		)
		assertIncomeRowCount(t, f, 0)
	})

	t.Run("Cross-only mode conflict rolls back every write", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeIsolated, true)
		seedIncomeWallet(t, f, wallet(100, position(f.venueID, "cross", 0)))

		if _, _, err := f.repo.UpsertAndApply(f.ctx, isolatedRequest(f, "wrong-mode")); err == nil {
			t.Fatal("Cross position was accepted as an isolated Income target")
		}
		assertIncomeCashPartition(t, f,
			"100.000000000000000000",
			"100.000000000000000000",
			"100.000000000000000000",
		)
		assertIncomeRowCount(t, f, 0)
	})

	t.Run("duplicate exact isolated legs fail closed", func(t *testing.T) {
		f := newIncomeTestFixture(t, domain.MarginModeIsolated, true)
		seedIncomeWallet(t, f, wallet(0,
			position(f.venueID, "isolated", 40),
			position(f.venueID, "isolated", 60),
		))

		if _, _, err := f.repo.UpsertAndApply(f.ctx, isolatedRequest(f, "duplicate-exact")); err == nil {
			t.Fatal("duplicate exact isolated Income target was accepted")
		}
		assertIncomeCashPartition(t, f,
			"100.000000000000000000",
			"0.000000000000000000",
			"0.000000000000000000",
		)
		assertIncomeRowCount(t, f, 0)
	})
}

func TestIncomeListAfterReturnsDeliverableEntriesInIDOrder(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	pending := f.request(income.EntryPendingActual, "list-pending", "", "0")
	pending.Entry.ExchangeAmountDecimal = nil
	pending.WalletLegs = nil
	if _, _, err := f.repo.UpsertAndApply(f.ctx, pending); err != nil {
		t.Fatalf("insert pending list fixture: %v", err)
	}
	first, _, err := f.repo.UpsertAndApply(f.ctx, f.request(income.EntryConfirmed, "list-confirmed", "list-tran", "1"))
	if err != nil {
		t.Fatalf("insert confirmed list fixture: %v", err)
	}
	secondReq := f.request(income.EntryConfirmed, "list-confirmed-second", "list-tran-second", "2")
	second, _, err := f.repo.UpsertAndApply(f.ctx, secondReq)
	if err != nil {
		t.Fatalf("insert calculated list fixture: %v", err)
	}

	entries, err := f.repo.ListAfter(f.ctx, f.sessionID, first.IncomeEntryID-1, 1)
	if err != nil {
		t.Fatalf("list deliverable Income: %v", err)
	}
	if len(entries) != 1 || entries[0].IncomeEntryID != first.IncomeEntryID || entries[0].AppliedAmountDecimal != "1.000000000000000000" {
		t.Fatalf("first delivery page = %+v", entries)
	}
	entries, err = f.repo.ListAfter(f.ctx, f.sessionID, first.IncomeEntryID, 10)
	if err != nil {
		t.Fatalf("list after first Income: %v", err)
	}
	if len(entries) != 1 || entries[0].IncomeEntryID != second.IncomeEntryID || entries[0].Status != income.EntryConfirmed {
		t.Fatalf("second delivery page = %+v, want confirmed ID %d", entries, second.IncomeEntryID)
	}
}

func TestIncomeListAfterStopsBeforeUnresolvedLowerID(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	pendingRequest := f.request(income.EntryPendingActual, "list-blocking-pending", "", "0")
	pendingRequest.Entry.ExchangeAmountDecimal = nil
	pendingRequest.WalletLegs = nil
	pending, _, err := f.repo.UpsertAndApply(f.ctx, pendingRequest)
	if err != nil {
		t.Fatalf("insert blocking pending Income: %v", err)
	}
	later, _, err := f.repo.UpsertAndApply(
		f.ctx,
		f.request(income.EntryConfirmed, "list-later-confirmed", "list-later-tran", "1"),
	)
	if err != nil {
		t.Fatalf("insert later confirmed Income: %v", err)
	}

	entries, err := f.repo.ListAfter(f.ctx, f.sessionID, pending.IncomeEntryID-1, 10)
	if err != nil {
		t.Fatalf("list while lower Income is pending: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("page crossed unresolved Income %d and returned %+v", pending.IncomeEntryID, entries)
	}

	confirmation := f.request(income.EntryConfirmed, pending.SettlementKey, "list-blocking-tran", "0.5")
	confirmed, outcome, err := f.repo.UpsertAndApply(f.ctx, confirmation)
	if err != nil {
		t.Fatalf("confirm blocking Income: %v", err)
	}
	if confirmed.IncomeEntryID != pending.IncomeEntryID || !outcome.Transitioned || !outcome.Applied {
		t.Fatalf("pending confirmation = entry:%+v outcome:%+v", confirmed, outcome)
	}

	firstPage, err := f.repo.ListAfter(f.ctx, f.sessionID, pending.IncomeEntryID-1, 1)
	if err != nil {
		t.Fatalf("list first page after confirmation: %v", err)
	}
	if len(firstPage) != 1 || firstPage[0].IncomeEntryID != pending.IncomeEntryID {
		t.Fatalf("first page after confirmation = %+v", firstPage)
	}
	secondPage, err := f.repo.ListAfter(f.ctx, f.sessionID, pending.IncomeEntryID, 1)
	if err != nil {
		t.Fatalf("list second page after confirmation: %v", err)
	}
	if len(secondPage) != 1 || secondPage[0].IncomeEntryID != later.IncomeEntryID {
		t.Fatalf("second page after confirmation = %+v, want ID %d", secondPage, later.IncomeEntryID)
	}
	finalPage, err := f.repo.ListAfter(f.ctx, f.sessionID, later.IncomeEntryID, 1)
	if err != nil {
		t.Fatalf("list after delivered prefix: %v", err)
	}
	if len(finalPage) != 0 {
		t.Fatalf("entries were delivered more than once: %+v", finalPage)
	}
}

func TestIncomeWorkerCursorPersistsAndNeverMovesBackward(t *testing.T) {
	f := newIncomeTestFixture(t, domain.MarginModeCross, true)
	venue, err := f.repo.GetVenue(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatalf("get test Venue: %v", err)
	}

	for _, cursor := range []int64{8, 6} {
		wallet := incomeTestWallet(domain.MarginModeCross, cursor)
		if err := f.repo.UpsertVenueWalletState(f.ctx, venue, domain.OnlinePortfolioInfo{
			PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
			TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
		}); err != nil {
			t.Fatalf("write Venue cursor %d: %v", cursor, err)
		}
		if err := f.repo.UpdatePortfolioState(f.ctx, domain.OnlinePortfolioInfo{
			PortfolioID: f.portfolioID, Environment: domain.EnvironmentDemo, Futures: wallet,
			TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
		}); err != nil {
			t.Fatalf("write Portfolio cursor %d: %v", cursor, err)
		}
	}

	venueState, err := f.repo.GetVenueWalletState(f.ctx, f.venueID, f.userID)
	if err != nil {
		t.Fatalf("read Venue wallet cursor: %v", err)
	}
	portfolioState, err := f.repo.GetPortfolioState(f.ctx, f.portfolioID)
	if err != nil {
		t.Fatalf("read Portfolio wallet cursor: %v", err)
	}
	if venueState.Futures.LastAppliedIncomeEntryID != 8 || portfolioState.Futures.LastAppliedIncomeEntryID != 8 {
		t.Fatalf("stored cursors = Venue:%d Portfolio:%d, want monotonic 8/8",
			venueState.Futures.LastAppliedIncomeEntryID, portfolioState.Futures.LastAppliedIncomeEntryID)
	}
	assertIncomeSnapshotNumber(t, f, "venue_wallet_states", "{futures,last_applied_income_entry_id}", "8")
}

func assertIncomeRowCount(t *testing.T, f incomeTestFixture, want int) {
	t.Helper()
	var got int
	if err := f.repo.db.QueryRowContext(f.ctx, `SELECT COUNT(*) FROM venue_income_entries WHERE venue_id = $1`, f.venueID).Scan(&got); err != nil {
		t.Fatalf("count Income rows: %v", err)
	}
	if got != want {
		t.Fatalf("Income row count = %d, want %d", got, want)
	}
}

func assertIncomeExactBalance(t *testing.T, f incomeTestFixture, want string) {
	t.Helper()
	for _, query := range []struct {
		name string
		sql  string
	}{
		{"Venue wallet", `SELECT wallet_balance::numeric(38,18)::text FROM venue_wallet_states WHERE venue_id = $1`},
		{"Venue total", `SELECT total_value::numeric(38,18)::text FROM venue_wallet_states WHERE venue_id = $1`},
		{"Venue available", `SELECT available_balance::numeric(38,18)::text FROM venue_wallet_states WHERE venue_id = $1`},
		{"Portfolio wallet", `SELECT wallet_balance::numeric(38,18)::text FROM portfolios WHERE portfolio_id = $1`},
		{"Portfolio total", `SELECT total_value::numeric(38,18)::text FROM portfolios WHERE portfolio_id = $1`},
		{"Portfolio available", `SELECT available_balance::numeric(38,18)::text FROM portfolios WHERE portfolio_id = $1`},
	} {
		var got string
		id := f.venueID
		if strings.HasPrefix(query.name, "Portfolio") {
			id = f.portfolioID
		}
		if err := f.repo.db.QueryRowContext(f.ctx, query.sql, id).Scan(&got); err != nil {
			t.Fatalf("read exact %s: %v", query.name, err)
		}
		if got != want {
			t.Errorf("%s = %s, want exact %s", query.name, got, want)
		}
	}
}

func assertIncomeCashPartition(
	t *testing.T,
	f incomeTestFixture,
	wantWallet string,
	wantAvailable string,
	wantCross string,
) {
	t.Helper()
	for _, target := range []struct {
		name  string
		table string
		where string
		id    int64
	}{
		{name: "Venue", table: "venue_wallet_states", where: "venue_id", id: f.venueID},
		{name: "Portfolio", table: "portfolios", where: "portfolio_id", id: f.portfolioID},
	} {
		query := fmt.Sprintf(`
			SELECT wallet_balance::numeric(38,18)::text,
			       total_value::numeric(38,18)::text,
			       available_balance::numeric(38,18)::text,
			       (snapshot_json #>> '{futures,wallet_balance}')::numeric(38,18)::text,
			       COALESCE((snapshot_json #>> '{futures,available_balance}')::numeric, 0)::numeric(38,18)::text,
			       (snapshot_json #>> '{futures,total_cross_wallet_balance}')::numeric(38,18)::text
			FROM %s WHERE %s = $1`, target.table, target.where)
		var wallet, total, available, snapshotWallet, snapshotAvailable, snapshotCross string
		if err := f.repo.db.QueryRowContext(f.ctx, query, target.id).Scan(
			&wallet, &total, &available, &snapshotWallet, &snapshotAvailable, &snapshotCross,
		); err != nil {
			t.Fatalf("read exact %s Income cash partition: %v", target.name, err)
		}
		for field, value := range map[string]string{
			"wallet_balance":                  wallet,
			"total_value":                     total,
			"snapshot futures.wallet_balance": snapshotWallet,
		} {
			if value != wantWallet {
				t.Errorf("%s %s = %s, want exact %s", target.name, field, value, wantWallet)
			}
		}
		for field, value := range map[string]string{
			"available_balance":                  available,
			"snapshot futures.available_balance": snapshotAvailable,
		} {
			if value != wantAvailable {
				t.Errorf("%s %s = %s, want exact %s", target.name, field, value, wantAvailable)
			}
		}
		if snapshotCross != wantCross {
			t.Errorf("%s snapshot futures.total_cross_wallet_balance = %s, want exact %s", target.name, snapshotCross, wantCross)
		}
	}
}

func assertIncomeExactPortfolioBalance(t *testing.T, f incomeTestFixture, want string) {
	t.Helper()
	for _, query := range []struct {
		name string
		sql  string
	}{
		{"Portfolio wallet", `SELECT wallet_balance::numeric(38,18)::text FROM portfolios WHERE portfolio_id = $1`},
		{"Portfolio total", `SELECT total_value::numeric(38,18)::text FROM portfolios WHERE portfolio_id = $1`},
	} {
		var got string
		if err := f.repo.db.QueryRowContext(f.ctx, query.sql, f.portfolioID).Scan(&got); err != nil {
			t.Fatalf("read exact %s: %v", query.name, err)
		}
		if got != want {
			t.Errorf("%s = %s, want exact %s", query.name, got, want)
		}
	}
}

func assertIncomeSnapshotNumber(t *testing.T, f incomeTestFixture, table, path, want string) {
	t.Helper()
	var query string
	var id int64
	switch table {
	case "venue_wallet_states":
		query = `SELECT (snapshot_json #>> $1)::numeric::text FROM venue_wallet_states WHERE venue_id = $2`
		id = f.venueID
	case "portfolios":
		query = `SELECT (snapshot_json #>> $1)::numeric::text FROM portfolios WHERE portfolio_id = $2`
		id = f.portfolioID
	default:
		t.Fatalf("unsupported snapshot table %q", table)
	}
	var got string
	if err := f.repo.db.QueryRowContext(f.ctx, query, path, id).Scan(&got); err != nil {
		t.Fatalf("read %s snapshot %s: %v", table, path, err)
	}
	if got != want {
		t.Fatalf("%s snapshot %s = %s, want exact %s", table, path, got, want)
	}
}

func assertIncomePositionWallet(t *testing.T, f incomeTestFixture, positionSide, want string) {
	t.Helper()
	var got string
	err := f.repo.db.QueryRowContext(f.ctx, `
		SELECT (position ->> 'isolated_wallet')::numeric(38,18)::text
		FROM venue_wallet_states,
		     jsonb_array_elements(snapshot_json #> '{futures,positions}') AS position
		WHERE venue_id = $1
		  AND position ->> 'symbol' = 'BTCUSDT'
		  AND position ->> 'position_side' = $2`, f.venueID, positionSide).Scan(&got)
	if err != nil {
		t.Fatalf("read %s isolated wallet: %v", positionSide, err)
	}
	if got != want {
		t.Fatalf("%s isolated wallet = %s, want exact %s", positionSide, got, want)
	}
}

func assertIncomePositionWalletForRoute(
	t *testing.T,
	f incomeTestFixture,
	venueID int64,
	marginMode string,
	want string,
) {
	t.Helper()
	for _, target := range []struct {
		name  string
		table string
		where string
		id    int64
	}{
		{name: "Venue", table: "venue_wallet_states", where: "venue_id", id: f.venueID},
		{name: "Portfolio", table: "portfolios", where: "portfolio_id", id: f.portfolioID},
	} {
		if target.table == "venue_wallet_states" && venueID != f.venueID {
			continue
		}
		query := fmt.Sprintf(`
			SELECT COALESCE((position ->> 'isolated_wallet')::numeric, 0)::numeric(38,18)::text
			FROM %s,
			     jsonb_array_elements(snapshot_json #> '{futures,positions}') AS position
			WHERE %s = $1
			  AND (position ->> 'venue_id')::bigint = $2
			  AND position ->> 'symbol' = 'BTCUSDT'
			  AND position ->> 'position_side' = 'LONG'
			  AND position ->> 'margin_mode' = $3`, target.table, target.where)
		var got string
		if err := f.repo.db.QueryRowContext(
			f.ctx, query, target.id, venueID, marginMode,
		).Scan(&got); err != nil {
			t.Fatalf("read exact %s %d/%s isolated wallet: %v", target.name, venueID, marginMode, err)
		}
		if got != want {
			t.Errorf("%s %d/%s isolated wallet = %s, want exact %s", target.name, venueID, marginMode, got, want)
		}
	}
}

func assertIncomeHistoricalSnapshotCount(t *testing.T, f incomeTestFixture, want int) {
	t.Helper()
	var got int
	if err := f.repo.db.QueryRowContext(f.ctx, `
		SELECT COUNT(*) FROM portfolio_snapshots WHERE portfolio_id = $1 AND session_id = $2`,
		f.portfolioID, f.sessionID).Scan(&got); err != nil {
		t.Fatalf("count historical Income snapshots: %v", err)
	}
	if got != want {
		t.Fatalf("historical Income snapshot count = %d, want %d", got, want)
	}
}

func assertIncomeHistoricalSnapshot(
	t *testing.T,
	f incomeTestFixture,
	wantTime time.Time,
	wantReason domain.SnapshotReason,
	wantBalance string,
	wantCursor string,
) {
	t.Helper()
	var gotTime time.Time
	var reason int16
	var strategyID sql.NullInt64
	var total, wallet, available, snapshotWallet, snapshotCursor string
	var sessionID string
	err := f.repo.db.QueryRowContext(f.ctx, `
		SELECT time, snapshot_reason, strategy_id, session_id,
		       total_value::numeric(38,18)::text,
		       wallet_balance::numeric(38,18)::text,
		       available_balance::numeric(38,18)::text,
		       (snapshot_json #>> '{futures,wallet_balance}')::numeric(38,18)::text,
		       COALESCE(snapshot_json #>> '{futures,last_applied_income_entry_id}', '0')
		FROM portfolio_snapshots
		WHERE portfolio_id = $1 AND session_id = $2`, f.portfolioID, f.sessionID).Scan(
		&gotTime, &reason, &strategyID, &sessionID, &total, &wallet, &available, &snapshotWallet, &snapshotCursor,
	)
	if err != nil {
		t.Fatalf("read historical Income snapshot: %v", err)
	}
	if !gotTime.Equal(wantTime) || reason != int16(wantReason) || sessionID != f.sessionID {
		t.Fatalf("historical Income snapshot identity = time:%s reason:%d session:%s, want time:%s reason:%d session:%s",
			gotTime, reason, sessionID, wantTime, wantReason, f.sessionID)
	}
	if !strategyID.Valid || strategyID.Int64 != f.strategyID {
		t.Fatalf("historical Income snapshot strategy_id = %+v, want %d", strategyID, f.strategyID)
	}
	for name, got := range map[string]string{
		"total": total, "wallet": wallet, "available": available, "snapshot wallet": snapshotWallet,
	} {
		if got != wantBalance {
			t.Errorf("historical Income snapshot %s = %s, want %s", name, got, wantBalance)
		}
	}
	if snapshotCursor != wantCursor {
		t.Fatalf("historical Income snapshot cursor = %s, want %s", snapshotCursor, wantCursor)
	}
}

func incomeSnapshotJSONText(t *testing.T, f incomeTestFixture, table string) string {
	t.Helper()
	var query string
	var id int64
	switch table {
	case "venue_wallet_states":
		query, id = `SELECT snapshot_json::text FROM venue_wallet_states WHERE venue_id = $1`, f.venueID
	case "portfolios":
		query, id = `SELECT snapshot_json::text FROM portfolios WHERE portfolio_id = $1`, f.portfolioID
	default:
		t.Fatalf("unsupported snapshot table %q", table)
	}
	var snapshot string
	if err := f.repo.db.QueryRowContext(f.ctx, query, id).Scan(&snapshot); err != nil {
		t.Fatalf("read %s current snapshot JSON: %v", table, err)
	}
	return snapshot
}
