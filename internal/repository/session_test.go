package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

func TestUpdateSessionFinishedPersistsBarsAndCompletion(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)

	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("session-update-%d", time.Now().UnixNano()),
		Description: "session update regression",
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	sessionID := fmt.Sprintf("session-update-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})

	startMs := int64(1779465600000)
	endMs := int64(1779552000000)
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		Environment:    domain.EnvironmentBacktest,
		Status:         "running",
		Interval:       "1m",
		StartTimeMs:    &startMs,
		EndTimeMs:      &endMs,
		RuntimeID:      "rt-session-update",
		RuntimeSource:  "hosted",
		RuntimeName:    "session-update-runtime",
		SessionType:    "backtest",
		RuntimeVersion: "test",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save session: %v", err)
	}

	if err := repo.UpdateSession(ctx, sessionID, "finished", 1440, "", "rt-session-update"); err != nil {
		t.Fatalf("update session: %v", err)
	}

	got, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	if got.Status != "finished" {
		t.Fatalf("status = %q, want finished", got.Status)
	}
	if got.BarsProcessed != 1440 {
		t.Fatalf("bars processed = %d, want 1440", got.BarsProcessed)
	}
	if got.CompletedAt == nil {
		t.Fatalf("completed_at is nil, want completion timestamp")
	}
}

func TestUpdateSessionAllowsSameTerminalFinalizationOnly(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)

	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("session-terminal-final-%d", time.Now().UnixNano()),
		Description: "terminal finalization regression",
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	sessionID := fmt.Sprintf("session-terminal-final-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})

	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		Environment:    domain.EnvironmentDemo,
		Status:         "running",
		Interval:       "1m",
		RuntimeID:      "rt-terminal-final",
		RuntimeSource:  "hosted",
		RuntimeName:    "terminal-final-runtime",
		SessionType:    "demo",
		RuntimeVersion: "test",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save session: %v", err)
	}

	if err := repo.UpdateSession(ctx, sessionID, "stopped", 1, "", "rt-terminal-final"); err != nil {
		t.Fatalf("first terminal update: %v", err)
	}
	if err := repo.UpdateSession(ctx, sessionID, "stopped", 2, "", "rt-terminal-final"); err != nil {
		t.Fatalf("same terminal finalization: %v", err)
	}
	got, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get session: %v", err)
	}
	if got.Status != "stopped" || got.BarsProcessed != 2 {
		t.Fatalf("session = %+v, want stopped with final bars=2", got)
	}
	if err := repo.UpdateSession(ctx, sessionID, "running", 3, "", "rt-terminal-final"); err != ErrNotFound {
		t.Fatalf("terminal mutation error = %v, want ErrNotFound", err)
	}
}

func createPendingTransitionFixture(t *testing.T, prefix string) (*TimescaleRepository, context.Context, domain.User, int64) {
	t.Helper()
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()),
		Description: "pending session transition regression",
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE portfolio_id = $1`, portfolioID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})
	return repo, ctx, user, portfolioID
}

func savePendingTransitionSession(t *testing.T, repo *TimescaleRepository, ctx context.Context, user domain.User, portfolioID int64, sessionID string) {
	t.Helper()
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      sessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		StrategyID:     7,
		Environment:    domain.EnvironmentBacktest,
		Status:         "pending",
		Interval:       "1m",
		RuntimeID:      "rt-pending-transition",
		RuntimeSource:  "hosted",
		RuntimeName:    "pending-transition-runtime",
		SessionType:    "backtest",
		RuntimeVersion: "test",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save pending session: %v", err)
	}
}

func TestPendingSessionRoundTrip(t *testing.T) {
	repo, ctx, user, portfolioID := createPendingTransitionFixture(t, "pending-round-trip")
	sessionID := fmt.Sprintf("pending-round-trip-%d", time.Now().UnixNano())
	savePendingTransitionSession(t, repo, ctx, user, portfolioID, sessionID)

	got, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get pending session: %v", err)
	}
	if got.SessionID != sessionID || got.PortfolioID != portfolioID || got.UserID != user.ID {
		t.Fatalf("pending ownership round trip = %+v", got)
	}
	if got.Status != "pending" || got.RuntimeID != "rt-pending-transition" {
		t.Fatalf("pending lifecycle round trip = %+v", got)
	}
	if got.StartedAt.IsZero() {
		t.Fatal("pending started_at is zero")
	}
	if got.CompletedAt != nil {
		t.Fatalf("pending completed_at = %v, want nil", got.CompletedAt)
	}
}

func TestUpdateSessionPersistsLegacyAndTypedErrorAtomically(t *testing.T) {
	repo, ctx, user, portfolioID := createPendingTransitionFixture(t, "typed-session-error")
	sessionID := fmt.Sprintf("typed-session-error-%d", time.Now().UnixNano())
	savePendingTransitionSession(t, repo, ctx, user, portfolioID, sessionID)
	errorPayload := SessionError{
		Text:       "legacy display text",
		Code:       "PLATFORM_ROUTE_UNAVAILABLE",
		Message:    "portfolio route is unavailable",
		DetailJSON: `{"runtime_id":"rt-pending-transition","retryable":true}`,
	}

	if err := repo.UpdateSessionWithIndicatorFinalization(
		ctx, sessionID, "failed", 17, errorPayload,
		"rt-pending-transition", nil, "pending",
	); err != nil {
		t.Fatalf("persist typed Session error: %v", err)
	}
	got, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get typed Session error: %v", err)
	}
	if got.Status != "failed" || got.BarsProcessed != 17 ||
		got.Error != errorPayload.Text || got.ErrorCode != errorPayload.Code ||
		got.ErrorMessage != errorPayload.Message {
		t.Fatalf("stored typed Session error = %+v", got)
	}
	var wantDetail, gotDetail any
	if err := json.Unmarshal([]byte(errorPayload.DetailJSON), &wantDetail); err != nil {
		t.Fatalf("decode expected typed Session error detail: %v", err)
	}
	if err := json.Unmarshal([]byte(got.ErrorDetailJSON), &gotDetail); err != nil {
		t.Fatalf("decode stored typed Session error detail: %v", err)
	}
	if !reflect.DeepEqual(gotDetail, wantDetail) {
		t.Fatalf("stored typed Session error detail = %s, want semantic JSON %s", got.ErrorDetailJSON, errorPayload.DetailJSON)
	}
}

func TestUpdateSessionRejectsInvalidDetailBeforeDatabaseCast(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	err := repo.UpdateSessionWithIndicatorFinalization(
		ctx, "unused", "failed", 0,
		SessionError{DetailJSON: `null`}, "", nil, "",
	)
	if err == nil || !strings.Contains(err.Error(), "JSON object") {
		t.Fatalf("invalid detail error = %v", err)
	}
}

func TestPendingTransitionsOnlyToRunningOrFailed(t *testing.T) {
	repo, ctx, user, portfolioID := createPendingTransitionFixture(t, "pending-transitions")
	runningID := fmt.Sprintf("pending-running-%d", time.Now().UnixNano())
	failedID := fmt.Sprintf("pending-failed-%d", time.Now().UnixNano())
	savePendingTransitionSession(t, repo, ctx, user, portfolioID, runningID)
	savePendingTransitionSession(t, repo, ctx, user, portfolioID, failedID)

	if err := repo.UpdateSession(ctx, runningID, "stopped", 0, "", "rt-pending-transition"); err != ErrNotFound {
		t.Fatalf("pending -> stopped error = %v, want ErrNotFound", err)
	}
	if err := repo.UpdateSession(ctx, runningID, "running", 0, "", "rt-pending-transition"); err != nil {
		t.Fatalf("pending -> running: %v", err)
	}
	if got, err := repo.GetSession(ctx, runningID, user.ID); err != nil || got.Status != "running" {
		t.Fatalf("running transition result = %+v, err=%v", got, err)
	}
	if err := repo.UpdateSession(ctx, runningID, "pending", 0, "", "rt-pending-transition"); err != ErrNotFound {
		t.Fatalf("running -> pending error = %v, want ErrNotFound", err)
	}

	if err := repo.UpdateSession(ctx, failedID, "recoverable", 0, "startup failed", "rt-pending-transition"); err != ErrNotFound {
		t.Fatalf("pending -> recoverable error = %v, want ErrNotFound", err)
	}
	if err := repo.UpdateSession(ctx, failedID, "failed", 0, "startup failed", "rt-pending-transition"); err != nil {
		t.Fatalf("pending -> failed: %v", err)
	}
	if got, err := repo.GetSession(ctx, failedID, user.ID); err != nil || got.Status != "failed" {
		t.Fatalf("failed transition result = %+v, err=%v", got, err)
	}
}

func TestPendingStatusCASPreventsLateStartupFailureFromOverwritingRunning(t *testing.T) {
	repo, ctx, user, portfolioID := createPendingTransitionFixture(t, "pending-cas")
	sessionID := fmt.Sprintf("pending-cas-%d", time.Now().UnixNano())
	savePendingTransitionSession(t, repo, ctx, user, portfolioID, sessionID)

	if err := repo.UpdateSessionWithIndicatorFinalization(
		ctx, sessionID, "running", 0, SessionError{DetailJSON: "{}"}, "rt-pending-transition", nil, "pending",
	); err != nil {
		t.Fatalf("pending -> running CAS: %v", err)
	}
	if err := repo.UpdateSessionWithIndicatorFinalization(
		ctx, sessionID, "failed", 0, SessionError{Text: "startup timed out", DetailJSON: "{}"}, "rt-pending-transition", nil, "pending",
	); err != ErrNotFound {
		t.Fatalf("late pending -> failed CAS error = %v, want ErrNotFound", err)
	}
	got, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get accepted running Session: %v", err)
	}
	if got.Status != "running" {
		t.Fatalf("late cleanup changed accepted Session to %q", got.Status)
	}
}

func TestPendingTransitionCompletionTimestamps(t *testing.T) {
	repo, ctx, user, portfolioID := createPendingTransitionFixture(t, "pending-completion")
	sessionID := fmt.Sprintf("pending-completion-%d", time.Now().UnixNano())
	savePendingTransitionSession(t, repo, ctx, user, portfolioID, sessionID)

	pending, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get pending session: %v", err)
	}
	if pending.CompletedAt != nil {
		t.Fatalf("pending completed_at = %v, want nil", pending.CompletedAt)
	}
	if err := repo.UpdateSession(ctx, sessionID, "running", 0, "", "rt-pending-transition"); err != nil {
		t.Fatalf("pending -> running: %v", err)
	}
	running, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get running session: %v", err)
	}
	if running.CompletedAt != nil {
		t.Fatalf("running completed_at = %v, want nil", running.CompletedAt)
	}
	if err := repo.UpdateSession(ctx, sessionID, "failed", 0, "startup failed", "rt-pending-transition"); err != nil {
		t.Fatalf("running -> failed: %v", err)
	}
	failed, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("get failed session: %v", err)
	}
	if failed.CompletedAt == nil {
		t.Fatal("failed completed_at is nil")
	}
}

func TestRecoverableSessionDoesNotBlockPortfolioStart(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)

	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("session-recoverable-restart-%d", time.Now().UnixNano()),
		Description: "recoverable session restart regression",
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	recoverableSessionID := fmt.Sprintf("session-recoverable-%d", time.Now().UnixNano())
	runningSessionID := fmt.Sprintf("session-running-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE session_id IN ($1, $2)`, recoverableSessionID, runningSessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})

	completedAt := time.Now().UTC()
	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      recoverableSessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		Environment:    domain.EnvironmentDemo,
		Status:         "recoverable",
		Interval:       "1m",
		BarsProcessed:  10,
		Error:          "runtime heartbeat stale",
		RuntimeID:      "rt-recoverable-restart",
		RuntimeSource:  "hosted",
		RuntimeName:    "recoverable-runtime",
		SessionType:    "demo",
		RuntimeVersion: "test",
		StartedAt:      time.Now().Add(-time.Hour).UTC(),
		CompletedAt:    &completedAt,
	}); err != nil {
		t.Fatalf("save recoverable session: %v", err)
	}

	count, err := repo.CountActiveSessionsForPortfolio(ctx, user.ID, portfolioID)
	if err != nil {
		t.Fatalf("count active sessions: %v", err)
	}
	if count != 0 {
		t.Fatalf("active session count = %d, want 0 for recoverable-only portfolio", count)
	}

	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:      runningSessionID,
		PortfolioID:    portfolioID,
		UserID:         user.ID,
		Environment:    domain.EnvironmentDemo,
		Status:         "running",
		Interval:       "1m",
		RuntimeID:      "rt-running-after-recoverable",
		RuntimeSource:  "hosted",
		RuntimeName:    "running-runtime",
		SessionType:    "demo",
		RuntimeVersion: "test",
		StartedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save running session after recoverable: %v", err)
	}
}

func TestSaveSnapshotAllowsRepeatedBacktestMarketTimeAcrossSessions(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)

	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("snapshot-repeat-%d", time.Now().UnixNano()),
		Description: "snapshot repeat regression",
		Environment: domain.EnvironmentBacktest,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	sessionOne := fmt.Sprintf("snapshot-repeat-a-%d", time.Now().UnixNano())
	sessionTwo := fmt.Sprintf("snapshot-repeat-b-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolio_snapshots WHERE portfolio_id = $1`, portfolioID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})

	if err := repo.UpdatePortfolioState(ctx, domain.OnlinePortfolioInfo{
		PortfolioID:      portfolioID,
		Environment:      domain.EnvironmentBacktest,
		TotalValue:       1600,
		WalletBalance:    1600,
		AvailableBalance: 1600,
		Futures: domain.FuturesWallet{
			MarginMode:     "cross",
			PositionMode:   "one_way",
			InitialBalance: 1600,
			WalletBalance:  1600,
		},
	}); err != nil {
		t.Fatalf("update portfolio state: %v", err)
	}

	marketTime := time.UnixMilli(1780243200000).UTC()
	if err := repo.SaveSnapshot(ctx, portfolioID, domain.SnapshotReasonStrategyStart, 44, sessionOne, marketTime); err != nil {
		t.Fatalf("save first snapshot: %v", err)
	}
	if err := repo.SaveSnapshot(ctx, portfolioID, domain.SnapshotReasonStrategyStart, 44, sessionTwo, marketTime); err != nil {
		t.Fatalf("save second snapshot at same market time: %v", err)
	}

	for _, sessionID := range []string{sessionOne, sessionTwo} {
		rows, total, _, err := repo.ListSessionSnapshots(ctx, sessionID, user.ID, 10, 0)
		if err != nil {
			t.Fatalf("list snapshots for %s: %v", sessionID, err)
		}
		if total != 1 || len(rows) != 1 {
			t.Fatalf("snapshots for %s = total:%d rows:%d, want 1/1", sessionID, total, len(rows))
		}
		if !rows[0].Time.Equal(marketTime) || rows[0].SessionID != sessionID {
			t.Fatalf("snapshot row for %s = %+v, want same market time and session id", sessionID, rows[0])
		}
	}
}

func TestSavePreflightFailedSessionPersistsStructuredError(t *testing.T) {
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)

	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      user.ID,
		Name:        fmt.Sprintf("preflight-failed-%d", time.Now().UnixNano()),
		Description: "preflight failed regression",
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	sessionID := fmt.Sprintf("preflight-failed-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM strategy_sessions WHERE session_id = $1`, sessionID)
		_, _ = repo.db.ExecContext(context.Background(), `DELETE FROM portfolios WHERE portfolio_id = $1`, portfolioID)
	})

	if err := repo.SaveSession(ctx, domain.StrategySession{
		SessionID:       sessionID,
		UserID:          user.ID,
		PortfolioID:     portfolioID,
		StrategyID:      2,
		Environment:     domain.EnvironmentDemo,
		Status:          domain.SessionStatusPreflightFailed,
		ErrorCode:       "VENUE_MISSING",
		ErrorMessage:    "active venue is missing",
		ErrorDetailJSON: `{"exchange":1,"market":2}`,
	}); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	got, err := repo.GetSession(ctx, sessionID, user.ID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.Status != domain.SessionStatusPreflightFailed {
		t.Fatalf("status = %q, want %q", got.Status, domain.SessionStatusPreflightFailed)
	}
	if got.ErrorCode != "VENUE_MISSING" || got.ErrorMessage != "active venue is missing" {
		t.Fatalf("unexpected structured error fields: %+v", got)
	}
	if !strings.Contains(got.ErrorDetailJSON, `"exchange": 1`) || !got.StartedAt.IsZero() {
		t.Fatalf("unexpected preflight failure session: %+v", got)
	}
}

func TestTerminalSessionUpdateReleasesTargetAdmissions(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("terminal-admission-release-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
	); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	if err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
		[]domain.SessionTargetFact{{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
			ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
			RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
			RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
		}},
		nil,
	); err != nil {
		t.Fatalf("commit strategy launch: %v", err)
	}
	if err := fixture.repo.UpdateSession(
		fixture.ctx,
		operation.SessionID,
		"running",
		0,
		"",
		"runtime-strategy-leverage",
	); err != nil {
		t.Fatalf("activate committed Session: %v", err)
	}
	if err := fixture.repo.UpdateSession(
		fixture.ctx,
		operation.SessionID,
		"stopped",
		3,
		"",
		"runtime-strategy-leverage",
	); err != nil {
		t.Fatalf("stop committed Session: %v", err)
	}

	var state string
	var releasedAt *time.Time
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT state, released_at
		FROM strategy_target_admissions
		WHERE operation_id = $1`, operationID,
	).Scan(&state, &releasedAt); err != nil {
		t.Fatalf("load terminal admission: %v", err)
	}
	if state != domain.TargetAdmissionStateReleased || releasedAt == nil {
		t.Fatalf("terminal admission = state:%q released_at:%v", state, releasedAt)
	}
}

func TestRecoverableSessionRetainsTargetAdmissions(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("recoverable-admission-retained-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
	); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	if err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
		[]domain.SessionTargetFact{{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
			ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
			RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
			RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
		}},
		nil,
	); err != nil {
		t.Fatalf("commit strategy launch: %v", err)
	}
	if err := fixture.repo.UpdateSession(
		fixture.ctx,
		operation.SessionID,
		"running",
		0,
		"",
		"runtime-strategy-leverage",
	); err != nil {
		t.Fatalf("activate committed Session: %v", err)
	}
	if _, err := fixture.repo.MarkRuntimeSessionsRecoverable(
		fixture.ctx,
		"runtime-strategy-leverage",
		"runtime unavailable",
	); err != nil {
		t.Fatalf("mark runtime Sessions recoverable: %v", err)
	}

	var state string
	var releasedAt *time.Time
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT state, released_at
		FROM strategy_target_admissions
		WHERE operation_id = $1`, operationID,
	).Scan(&state, &releasedAt); err != nil {
		t.Fatalf("load recoverable admission: %v", err)
	}
	if state != domain.TargetAdmissionStateActive || releasedAt != nil {
		t.Fatalf("recoverable admission = state:%q released_at:%v", state, releasedAt)
	}
}

func TestRuntimeDeathFailsPendingSessionAndReleasesTargetAdmissions(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("pending-runtime-death-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
	); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	if err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
		[]domain.SessionTargetFact{{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
			ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
			RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
			RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
		}},
		nil,
	); err != nil {
		t.Fatalf("commit strategy launch: %v", err)
	}

	marked, err := fixture.repo.MarkRuntimeSessionsRecoverable(
		fixture.ctx,
		"runtime-strategy-leverage",
		"runtime died before worker start",
	)
	if err != nil {
		t.Fatalf("mark runtime Sessions after pending crash: %v", err)
	}
	if marked != 1 {
		t.Fatalf("marked Sessions = %d, want 1", marked)
	}

	var sessionStatus int16
	var sessionError, admissionState string
	var releasedAt *time.Time
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT s.status, s.error, a.state, a.released_at
		FROM strategy_sessions s
		JOIN strategy_target_admissions a ON a.session_id = s.session_id
		WHERE s.session_id = $1`, operation.SessionID,
	).Scan(&sessionStatus, &sessionError, &admissionState, &releasedAt); err != nil {
		t.Fatalf("load pending crash recovery: %v", err)
	}
	if sessionStatus != sessionStatusCode("failed") ||
		sessionError != "runtime died before worker start" ||
		admissionState != domain.TargetAdmissionStateReleased ||
		releasedAt == nil {
		t.Fatalf(
			"pending crash recovery = status:%d error:%q admission:%q released:%v",
			sessionStatus, sessionError, admissionState, releasedAt,
		)
	}
}

func TestReleaseSessionTargetAdmissionsHonorsSessionStatusBoundary(t *testing.T) {
	for _, test := range []struct {
		name          string
		status        string
		wantErr       error
		wantAdmission string
		wantReleased  bool
	}{
		{
			name: "running Session retains admission", status: "running",
			wantErr: ErrConflict, wantAdmission: domain.TargetAdmissionStateActive,
		},
		{
			name: "recoverable Session retains admission", status: "recoverable",
			wantErr: ErrConflict, wantAdmission: domain.TargetAdmissionStateActive,
		},
		{
			name: "terminal Session release is idempotent", status: "stopped",
			wantAdmission: domain.TargetAdmissionStateReleased, wantReleased: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newStrategyLeverageFixture(t)
			operationID := fmt.Sprintf("standalone-admission-release-%d", time.Now().UnixNano())
			operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
			if err := fixture.repo.BeginStrategyLaunch(
				fixture.ctx,
				operation,
				[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
			); err != nil {
				t.Fatalf("begin strategy launch: %v", err)
			}
			if err := fixture.repo.CommitStrategyLaunch(
				fixture.ctx,
				operationID,
				strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
				[]domain.SessionTargetFact{{
					VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
					Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
					Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
					ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
					RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
					RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
				}},
				nil,
			); err != nil {
				t.Fatalf("commit strategy launch: %v", err)
			}
			if err := fixture.repo.UpdateSession(
				fixture.ctx,
				operation.SessionID,
				"running",
				0,
				"",
				"runtime-strategy-leverage",
			); err != nil {
				t.Fatalf("activate committed Session: %v", err)
			}
			switch test.status {
			case "recoverable":
				if _, err := fixture.repo.MarkRuntimeSessionsRecoverable(
					fixture.ctx,
					"runtime-strategy-leverage",
					"runtime unavailable",
				); err != nil {
					t.Fatalf("mark runtime Sessions recoverable: %v", err)
				}
			case "stopped":
				if err := fixture.repo.UpdateSession(
					fixture.ctx,
					operation.SessionID,
					"stopped",
					0,
					"",
					"runtime-strategy-leverage",
				); err != nil {
					t.Fatalf("stop committed Session: %v", err)
				}
			}

			if err := fixture.repo.ReleaseSessionTargetAdmissions(fixture.ctx, operation.SessionID); err != test.wantErr {
				t.Fatalf("standalone release error = %v, want %v", err, test.wantErr)
			}
			if test.wantErr == nil {
				if err := fixture.repo.ReleaseSessionTargetAdmissions(fixture.ctx, operation.SessionID); err != nil {
					t.Fatalf("repeat terminal release: %v", err)
				}
			}

			var state string
			var releasedAt *time.Time
			if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
				SELECT state, released_at
				FROM strategy_target_admissions
				WHERE operation_id = $1`, operationID,
			).Scan(&state, &releasedAt); err != nil {
				t.Fatalf("load standalone release admission: %v", err)
			}
			if state != test.wantAdmission || (releasedAt != nil) != test.wantReleased {
				t.Fatalf("standalone release admission = state:%q released_at:%v", state, releasedAt)
			}
		})
	}
}
