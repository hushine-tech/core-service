package repository

import (
	"fmt"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/config"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/reconciliation"
)

func TestApplySpotRepairIsAtomicIdempotentAndMarksFailureRecoverable(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)
	seed := time.Now().UnixNano()
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID: user.ID, Name: fmt.Sprintf("spot-repair-%d", seed), Environment: domain.EnvironmentDemo,
	})
	if err != nil {
		t.Fatal(err)
	}
	venue, err := repo.CreateVenue(ctx, domain.Venue{
		UserID: user.ID, PortfolioID: &portfolioID,
		Exchange: domain.ExchangeBinance, Market: domain.MarketSpot, Environment: domain.EnvironmentDemo,
		DisplayName: fmt.Sprintf("spot-repair-venue-%d", seed), APIKey: fmt.Sprintf("key-%d", seed),
		CredentialInfo: "encrypted-test-value", CredentialKeyVersion: "v1", CredentialFingerprint: fmt.Sprintf("fp-%d", seed),
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := fmt.Sprintf("spot-repair-session-%d", seed)
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID: sessionID, PortfolioID: portfolioID, UserID: user.ID,
		Environment: domain.EnvironmentDemo, Status: "running", RuntimeID: "runtime-keep",
	}); err != nil {
		t.Fatal(err)
	}
	initialPortfolio := domain.OnlinePortfolioInfo{
		PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
		Futures:    domain.FuturesWallet{WalletBalance: 100},
		Spot:       domain.SpotWallet{Assets: []domain.SpotAsset{{Asset: "BTC", FreeDecimal: "0.90000000", LockedDecimal: "0"}}},
		TotalValue: 100, WalletBalance: 100, AvailableBalance: 100,
	}
	if err := repo.UpdatePortfolioState(ctx, initialPortfolio); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpsertVenueWalletState(ctx, venue, domain.OnlinePortfolioInfo{
		PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{Asset: "BTC", FreeDecimal: "0.90000000", LockedDecimal: "0"}}},
	}); err != nil {
		t.Fatal(err)
	}

	req := reconciliation.SpotRepairRequest{
		RunID: fmt.Sprintf("repair-success-%d", seed), PortfolioID: portfolioID, VenueID: venue.VenueID, UserID: user.ID,
		SessionID: sessionID, Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo, Market: domain.MarketSpot,
		RepairSource: reconciliation.SpotRepairSourcePeriodic, TriggeredAt: time.Now().UTC(),
	}
	pendingReq := req
	pendingReq.RunID = fmt.Sprintf("repair-pending-%d", seed)
	pendingReq.RepairSource = reconciliation.SpotRepairSourceStopClose
	if err := repo.BeginSpotRepair(ctx, pendingReq); err != nil {
		t.Fatal(err)
	}
	pendingRetry := pendingReq
	pendingRetry.TriggeredAt = pendingReq.TriggeredAt.Add(time.Second)
	if err := repo.BeginSpotRepair(ctx, pendingRetry); err != nil {
		t.Fatalf("idempotent pending insert: %v", err)
	}
	var pendingCount int
	if err := repo.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM reconciliation_runs
		WHERE run_id=$1 AND repair_status='pending'`, pendingReq.RunID).Scan(&pendingCount); err != nil {
		t.Fatal(err)
	}
	if pendingCount != 1 {
		t.Fatalf("pending reconciliation rows=%d, want 1", pendingCount)
	}
	if found, ok, err := repo.FindSpotRepair(ctx, pendingReq.RunID); err != nil || ok {
		t.Fatalf("pending row must not masquerade as terminal: found=%+v ok=%t err=%v", found, ok, err)
	}
	authoritative := domain.OnlinePortfolioInfo{
		PortfolioID: portfolioID, Environment: domain.EnvironmentDemo,
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{
			{Asset: "BTC", FreeDecimal: "1.00000000", LockedDecimal: "0"},
			{Asset: "BNB", FreeDecimal: "0.01000000", LockedDecimal: "0"},
		}},
		TotalValue: 50_000, WalletBalance: 50_000, AvailableBalance: 50_000,
	}
	commit := reconciliation.SpotRepairCommit{
		Request: req, Local: initialPortfolio, Authoritative: authoritative,
		ObservedDiff: reconciliation.Compare(initialPortfolio, authoritative, reconciliation.NewThresholds(config.DefaultReconciliationConfig().Thresholds)),
		RepairedIdentities: []domain.SpotRepairIdentity{{
			VenueID: venue.VenueID, Exchange: domain.ExchangeBinance, Market: domain.MarketSpot,
			Symbol: "BTCUSDT", ExchangeOrderID: "1001", ExchangeTradeID: "9001",
		}},
	}
	result, err := repo.ApplySpotRepair(ctx, commit)
	if err != nil {
		t.Fatal(err)
	}
	if !result.HardPass || result.RepairStatus != reconciliation.SpotRepairStatusSucceeded {
		t.Fatalf("result = %+v", result)
	}
	duplicate, err := repo.ApplySpotRepair(ctx, commit)
	if err != nil || duplicate.RunID != result.RunID {
		t.Fatalf("duplicate result=%+v err=%v", duplicate, err)
	}
	local, err := repo.ReadSpotRepairLocalState(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(local.Spot.Assets) != 2 || local.Spot.Assets[1].Asset != "BNB" {
		t.Fatalf("repaired venue state = %+v", local.Spot.Assets)
	}
	portfolio, err := repo.GetPortfolioState(ctx, portfolioID)
	if err != nil {
		t.Fatal(err)
	}
	if portfolio.Futures.WalletBalance != 100 || len(portfolio.Spot.Assets) != 2 {
		t.Fatalf("merged Portfolio state = %+v", portfolio)
	}

	failureReq := req
	failureReq.RunID = fmt.Sprintf("repair-failure-%d", seed)
	failureReq.RepairSource = reconciliation.SpotRepairSourceAcceptedTimeout
	if err := repo.FailSpotRepair(ctx, reconciliation.SpotRepairFailure{
		Request: failureReq, RepairSource: reconciliation.SpotRepairSourceAcceptedTimeout,
		Cause: "account unavailable", SessionError: "SPOT_RECONCILIATION_FAILED:" + failureReq.RunID,
	}); err != nil {
		t.Fatal(err)
	}
	var failureCause string
	if err := repo.db.QueryRowContext(ctx, `
		SELECT portfolio_diff_json->>'failure_cause'
		FROM reconciliation_runs WHERE run_id=$1`, failureReq.RunID).Scan(&failureCause); err != nil {
		t.Fatal(err)
	}
	if failureCause != "account unavailable" {
		t.Fatalf("failed repair cause=%q, want account unavailable", failureCause)
	}
	session, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if session.Status != "recoverable" || session.RuntimeID != "runtime-keep" || session.Error != "SPOT_RECONCILIATION_FAILED:"+failureReq.RunID {
		t.Fatalf("failed repair session = %+v", session)
	}
	found, ok, err := repo.FindSpotRepair(ctx, failureReq.RunID)
	if err != nil || !ok || found.RepairStatus != reconciliation.SpotRepairStatusFailed {
		t.Fatalf("failed repair lookup=%+v ok=%t err=%v", found, ok, err)
	}
	runs, total, hasMore, err := repo.ListReconciliationRuns(ctx, sessionID, user.ID, 20, 0)
	if err != nil {
		t.Fatalf("list failed Spot repair: %v", err)
	}
	if total != 3 || hasMore {
		t.Fatalf("failed repair list total=%d hasMore=%t, want 3/false", total, hasMore)
	}
	var failedRun *domain.ReconciliationRun
	for i := range runs {
		if runs[i].RunID == failureReq.RunID {
			failedRun = &runs[i]
			break
		}
	}
	if failedRun == nil {
		t.Fatalf("failed repair %q missing from runs: %+v", failureReq.RunID, runs)
	}
	if failedRun.PortfolioID != portfolioID || failedRun.UserID != user.ID ||
		failedRun.SessionID != sessionID || failedRun.Environment != domain.EnvironmentDemo ||
		failedRun.SnapshotReason != domain.SnapshotReasonRestartRecovery ||
		failedRun.RunType != domain.ReconciliationRunEvent ||
		failedRun.RepairSource != string(reconciliation.SpotRepairSourceAcceptedTimeout) ||
		failedRun.RepairStatus != reconciliation.SpotRepairStatusFailed ||
		failedRun.HardPass || failedRun.SoftPass {
		t.Fatalf("failed repair round-trip = %+v", *failedRun)
	}
}

func TestSpotValuationUnavailableUsesExactBalancesOnly(t *testing.T) {
	unavailable, err := spotValuationUnavailable(domain.OnlinePortfolioInfo{
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "BTC", FreeDecimal: "0.01", LockedDecimal: "0",
		}}},
	})
	if err != nil || !unavailable {
		t.Fatalf("exact non-zero unpriced balance unavailable=%t err=%v, want true/nil", unavailable, err)
	}
	if _, err := spotValuationUnavailable(domain.OnlinePortfolioInfo{
		Spot: domain.SpotWallet{Assets: []domain.SpotAsset{{
			Asset: "BTC", FreeDecimal: "invalid", LockedDecimal: "0",
		}}},
	}); err == nil {
		t.Fatal("invalid exact Spot repair balance was silently accepted")
	}
}
