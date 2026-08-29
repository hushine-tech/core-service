package repository

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/lib/pq"
)

type strategyLeverageFixture struct {
	repo         *TimescaleRepository
	ctx          context.Context
	user         domain.User
	portfolioOne int64
	portfolioTwo int64
	venueOne     domain.Venue
	venueTwo     domain.Venue
	fingerprint  string
}

func newStrategyLeverageFixture(t *testing.T) strategyLeverageFixture {
	t.Helper()
	repo, ctx := notificationTestRepo(t)
	user := createNotificationTestUser(t, ctx, repo)
	seed := time.Now().UnixNano()
	portfolioOne := createStrategyLeveragePortfolio(t, ctx, repo, user.ID, seed, "one")
	portfolioTwo := createStrategyLeveragePortfolio(t, ctx, repo, user.ID, seed, "two")
	fingerprint := fmt.Sprintf("test-fingerprint-%d", seed)
	venueOne := createStrategyLeverageVenue(t, ctx, repo, user.ID, portfolioOne, seed, 1, fingerprint)
	venueTwo := createStrategyLeverageVenue(t, ctx, repo, user.ID, portfolioTwo, seed, 2, fingerprint)

	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_, _ = repo.db.ExecContext(cleanupCtx, `
			DELETE FROM strategy_leverage_notification_outbox
			WHERE portfolio_id IN ($1, $2)`, portfolioOne, portfolioTwo)
		_, _ = repo.db.ExecContext(cleanupCtx, `
			DELETE FROM strategy_launch_operations
			WHERE user_id = $1 AND portfolio_id IN ($2, $3)`,
			user.ID, portfolioOne, portfolioTwo)
		_, _ = repo.db.ExecContext(cleanupCtx, `
			DELETE FROM strategy_sessions
			WHERE user_id = $1 AND portfolio_id IN ($2, $3)`,
			user.ID, portfolioOne, portfolioTwo)
		_, _ = repo.db.ExecContext(cleanupCtx,
			`DELETE FROM venues WHERE venue_id IN ($1, $2)`, venueOne.VenueID, venueTwo.VenueID)
		_, _ = repo.db.ExecContext(cleanupCtx,
			`DELETE FROM portfolios WHERE portfolio_id IN ($1, $2)`, portfolioOne, portfolioTwo)
	})

	return strategyLeverageFixture{
		repo:         repo,
		ctx:          ctx,
		user:         user,
		portfolioOne: portfolioOne,
		portfolioTwo: portfolioTwo,
		venueOne:     venueOne,
		venueTwo:     venueTwo,
		fingerprint:  fingerprint,
	}
}

func createStrategyLeveragePortfolio(
	t *testing.T,
	ctx context.Context,
	repo *TimescaleRepository,
	userID int64,
	seed int64,
	suffix string,
) int64 {
	t.Helper()
	portfolioID, err := repo.CreatePortfolio(ctx, domain.Portfolio{
		UserID:      userID,
		Name:        fmt.Sprintf("strategy-leverage-%s-%d", suffix, seed),
		Description: "strategy leverage repository acceptance",
		Environment: domain.EnvironmentDemo,
		Status:      domain.PortfolioStatusActive,
		CreatedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create leverage portfolio: %v", err)
	}
	return portfolioID
}

func createStrategyLeverageVenue(
	t *testing.T,
	ctx context.Context,
	repo *TimescaleRepository,
	userID, portfolioID, seed int64,
	ordinal int,
	fingerprint string,
) domain.Venue {
	t.Helper()
	venue, err := repo.CreateVenue(ctx, domain.Venue{
		UserID:                userID,
		PortfolioID:           &portfolioID,
		Exchange:              domain.ExchangeBinance,
		Market:                domain.MarketPerpetualFutures,
		Environment:           domain.EnvironmentDemo,
		Status:                domain.VenueStatusActive,
		DisplayName:           fmt.Sprintf("leverage-venue-%d", ordinal),
		APIKey:                fmt.Sprintf("test-api-key-%d-%d", seed, ordinal),
		CredentialInfo:        fmt.Sprintf("test-credential-%d-%d", seed, ordinal),
		CredentialKeyVersion:  "test",
		CredentialFingerprint: fingerprint,
		MarginMode:            domain.MarginModeCross,
		PositionMode:          domain.PositionModeOneWay,
	})
	if err != nil {
		t.Fatalf("create leverage venue: %v", err)
	}
	return venue
}

func strategyLaunchOperation(
	fixture strategyLeverageFixture,
	operationID string,
	portfolioID int64,
) domain.StrategyLaunchOperation {
	return domain.StrategyLaunchOperation{
		OperationID: operationID,
		UserID:      fixture.user.ID,
		PortfolioID: portfolioID,
		StrategyID:  71,
		SessionID:   operationID + "-session",
		Environment: domain.EnvironmentDemo,
		RuntimeID:   "runtime-strategy-leverage",
		State:       domain.StrategyLaunchStateApplying,
	}
}

func strategyTargetAdmission(
	fixture strategyLeverageFixture,
	venue domain.Venue,
	symbol string,
) domain.TargetAdmission {
	return domain.TargetAdmission{
		VenueID:               venue.VenueID,
		Exchange:              domain.ExchangeBinance,
		Environment:           domain.EnvironmentDemo,
		CredentialFingerprint: fixture.fingerprint,
		Market:                domain.MarketPerpetualFutures,
		Symbol:                symbol,
	}
}

func strategyLaunchSession(
	fixture strategyLeverageFixture,
	operationID string,
	portfolioID int64,
) domain.StrategySession {
	return domain.StrategySession{
		SessionID:      operationID + "-session",
		PortfolioID:    portfolioID,
		UserID:         fixture.user.ID,
		StrategyID:     71,
		Environment:    domain.EnvironmentDemo,
		Status:         "running",
		Interval:       "1m",
		RuntimeID:      "runtime-strategy-leverage",
		RuntimeSource:  "hosted",
		RuntimeName:    "strategy-leverage-runtime",
		SessionType:    "demo",
		RuntimeVersion: "test",
		SessionName:    "strategy leverage session",
		StartedAt:      time.Now().UTC(),
	}
}

func seedRecoverableStrategySession(
	t *testing.T,
	fixture strategyLeverageFixture,
	symbol string,
) (domain.StrategySession, domain.TargetAdmission) {
	t.Helper()
	operationID := fmt.Sprintf("launch-recoverable-source-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	admission := strategyTargetAdmission(fixture, fixture.venueOne, symbol)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{admission},
	); err != nil {
		t.Fatalf("begin recoverable source launch: %v", err)
	}
	session := strategyLaunchSession(fixture, operationID, fixture.portfolioOne)
	previousLeverage := int32(3)
	if err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		session,
		[]domain.SessionTargetFact{{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: symbol, EffectiveLeverage: 3, LeverageSource: "strategy_default",
			PreviousLeverage: &previousLeverage, ConfirmedLeverage: 3, ConfirmedAt: time.Now().UTC(),
			RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
			RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
		}},
		nil,
	); err != nil {
		t.Fatalf("commit recoverable source launch: %v", err)
	}
	if err := fixture.repo.UpdateSession(
		fixture.ctx,
		session.SessionID,
		"running",
		0,
		"",
		session.RuntimeID,
	); err != nil {
		t.Fatalf("publish recoverable source Session running: %v", err)
	}
	if _, err := fixture.repo.MarkRuntimeSessionsRecoverable(
		fixture.ctx,
		session.RuntimeID,
		"runtime disconnected",
	); err != nil {
		t.Fatalf("mark source Session recoverable: %v", err)
	}
	return session, admission
}

func TestBeginStrategyLaunchUsesCredentialSymbolAdmissionIdentity(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	seed := time.Now().UnixNano()
	firstID := fmt.Sprintf("launch-admission-first-%d", seed)
	duplicateID := fmt.Sprintf("launch-admission-duplicate-%d", seed)
	differentID := fmt.Sprintf("launch-admission-different-%d", seed)

	firstOperation := strategyLaunchOperation(fixture, firstID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		firstOperation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "btcusdt")},
	); err != nil {
		t.Fatalf("begin first strategy launch: %v", err)
	}

	var sessionID, state, storedSymbol string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT o.session_id, o.state, a.symbol
		FROM strategy_launch_operations o
		JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
		WHERE o.operation_id = $1`, firstID).Scan(&sessionID, &state, &storedSymbol); err != nil {
		t.Fatalf("load launch without Session: %v", err)
	}
	if sessionID != firstOperation.SessionID || state != domain.StrategyLaunchStateApplying || storedSymbol != "BTCUSDT" {
		t.Fatalf("launch journal = session:%q state:%q symbol:%q", sessionID, state, storedSymbol)
	}
	var sessionCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_sessions WHERE session_id = $1`, firstOperation.SessionID,
	).Scan(&sessionCount); err != nil {
		t.Fatalf("count pre-commit Sessions: %v", err)
	}
	if sessionCount != 0 {
		t.Fatalf("pre-commit Session count = %d, want 0", sessionCount)
	}

	duplicateOperation := strategyLaunchOperation(fixture, duplicateID, fixture.portfolioTwo)
	err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		duplicateOperation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueTwo, "BTCUSDT")},
	)
	if err != ErrConflict {
		t.Fatalf("duplicate credential/symbol admission error = %v, want ErrConflict", err)
	}
	var duplicateCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_launch_operations WHERE operation_id = $1`, duplicateID,
	).Scan(&duplicateCount); err != nil {
		t.Fatalf("count rolled-back duplicate operation: %v", err)
	}
	if duplicateCount != 0 {
		t.Fatalf("duplicate operation rows = %d, want transaction rollback", duplicateCount)
	}

	differentOperation := strategyLaunchOperation(fixture, differentID, fixture.portfolioTwo)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		differentOperation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueTwo, "ethusdt")},
	); err != nil {
		t.Fatalf("same credential with different symbol: %v", err)
	}
	if err := fixture.repo.FailStrategyLaunch(
		fixture.ctx,
		firstID,
		domain.StrategyLaunchOperation{State: domain.StrategyLaunchStateFailed},
		true,
	); err != nil {
		t.Fatalf("release first portfolio launch before fingerprint validation: %v", err)
	}

	wrongFingerprintID := fmt.Sprintf("launch-admission-wrong-fingerprint-%d", seed)
	wrongFingerprint := strategyTargetAdmission(fixture, fixture.venueOne, "ZECUSDT")
	wrongFingerprint.CredentialFingerprint = "not-the-persisted-fingerprint"
	err = fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, wrongFingerprintID, fixture.portfolioOne),
		[]domain.TargetAdmission{wrongFingerprint},
	)
	if err != ErrNotFound {
		t.Fatalf("unverified credential fingerprint error = %v, want ErrNotFound", err)
	}
}

func TestBeginStrategyLaunchRejectsConcurrentLaunchForSamePortfolioWithDisjointTargets(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	seed := time.Now().UnixNano()
	firstID := fmt.Sprintf("launch-same-portfolio-first-%d", seed)
	secondID := fmt.Sprintf("launch-same-portfolio-second-%d", seed)

	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, firstID, fixture.portfolioOne),
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
	); err != nil {
		t.Fatalf("begin first strategy launch: %v", err)
	}

	err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, secondID, fixture.portfolioOne),
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "ETHUSDT")},
	)
	if err != ErrConflict {
		t.Fatalf("same-portfolio disjoint-target launch error = %v, want ErrConflict", err)
	}

	var secondOperationCount int
	if err := fixture.repo.db.QueryRowContext(
		fixture.ctx,
		`SELECT COUNT(*) FROM strategy_launch_operations WHERE operation_id = $1`,
		secondID,
	).Scan(&secondOperationCount); err != nil {
		t.Fatalf("count second launch operation: %v", err)
	}
	if secondOperationCount != 0 {
		t.Fatalf("second launch operation rows = %d, want transaction rollback", secondOperationCount)
	}
}

func TestBeginStrategyLaunchSerializesSimultaneousSamePortfolioStarts(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	seed := time.Now().UnixNano()
	operationIDs := []string{
		fmt.Sprintf("launch-simultaneous-a-%d", seed),
		fmt.Sprintf("launch-simultaneous-b-%d", seed),
	}
	symbols := []string{"BTCUSDT", "ETHUSDT"}
	start := make(chan struct{})
	errorsByLaunch := make(chan error, len(operationIDs))
	for index := range operationIDs {
		index := index
		go func() {
			<-start
			errorsByLaunch <- fixture.repo.BeginStrategyLaunch(
				fixture.ctx,
				strategyLaunchOperation(
					fixture,
					operationIDs[index],
					fixture.portfolioOne,
				),
				[]domain.TargetAdmission{
					strategyTargetAdmission(fixture, fixture.venueOne, symbols[index]),
				},
			)
		}()
	}
	close(start)

	var successes, conflicts int
	for range operationIDs {
		switch err := <-errorsByLaunch; err {
		case nil:
			successes++
		case ErrConflict:
			conflicts++
		default:
			t.Fatalf("simultaneous launch error = %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf(
			"simultaneous launches = successes:%d conflicts:%d, want 1/1",
			successes,
			conflicts,
		)
	}

	var storedOperations int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT COUNT(*)
		FROM strategy_launch_operations
		WHERE operation_id = ANY($1)`, pq.Array(operationIDs),
	).Scan(&storedOperations); err != nil {
		t.Fatalf("count simultaneous launch operations: %v", err)
	}
	if storedOperations != 1 {
		t.Fatalf("stored simultaneous launch operations = %d, want 1", storedOperations)
	}
}

func TestBeginStrategyLaunchRejectsPortfolioWithPendingSession(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	pending := strategyLaunchSession(fixture, "pending-holder", fixture.portfolioOne)
	pending.Status = "pending"
	if err := fixture.repo.SaveSession(fixture.ctx, pending); err != nil {
		t.Fatalf("save pending session: %v", err)
	}

	err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(
			fixture,
			fmt.Sprintf("launch-after-pending-%d", time.Now().UnixNano()),
			fixture.portfolioOne,
		),
		nil,
	)
	if err != ErrConflict {
		t.Fatalf("launch with pending Session error = %v, want ErrConflict", err)
	}
}

func TestBeginStrategyLaunchAtomicallySupersedesRecoverableSession(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	seed := time.Now().UnixNano()
	previousSession, admission := seedRecoverableStrategySession(t, fixture, "BTCUSDT")

	resumedOperationID := fmt.Sprintf("launch-recoverable-resume-%d", seed)
	resumedOperation := strategyLaunchOperation(fixture, resumedOperationID, fixture.portfolioOne)
	resumedOperation.ResumeSessionID = previousSession.SessionID
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		resumedOperation,
		[]domain.TargetAdmission{admission},
	); err != nil {
		t.Fatalf("begin resumed strategy launch: %v", err)
	}

	var previousStatus, previousAdmissionState, resumedAdmissionState string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT session.status,
		       previous_admission.state,
		       resumed_admission.state
		FROM strategy_sessions session
		JOIN strategy_target_admissions previous_admission
		  ON previous_admission.session_id = session.session_id
		JOIN strategy_target_admissions resumed_admission
		  ON resumed_admission.operation_id = $2
		WHERE session.session_id = $1`,
		previousSession.SessionID,
		resumedOperationID,
	).Scan(&previousStatus, &previousAdmissionState, &resumedAdmissionState); err != nil {
		t.Fatalf("load atomic Resume transition: %v", err)
	}
	if previousStatus != "7" ||
		previousAdmissionState != domain.TargetAdmissionStateReleased ||
		resumedAdmissionState != domain.TargetAdmissionStateActive {
		t.Fatalf(
			"Resume transition = previous status:%q admission:%q resumed admission:%q",
			previousStatus,
			previousAdmissionState,
			resumedAdmissionState,
		)
	}
}

func TestBeginStrategyLaunchResumeRejectsMismatchedSourceBinding(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*domain.StrategyLaunchOperation, strategyLeverageFixture)
	}{
		{
			name: "user",
			mutate: func(operation *domain.StrategyLaunchOperation, _ strategyLeverageFixture) {
				operation.UserID++
			},
		},
		{
			name: "portfolio",
			mutate: func(operation *domain.StrategyLaunchOperation, fixture strategyLeverageFixture) {
				operation.PortfolioID = fixture.portfolioTwo
			},
		},
		{
			name: "environment",
			mutate: func(operation *domain.StrategyLaunchOperation, _ strategyLeverageFixture) {
				operation.Environment = domain.EnvironmentLive
			},
		},
		{
			name: "strategy",
			mutate: func(operation *domain.StrategyLaunchOperation, _ strategyLeverageFixture) {
				operation.StrategyID++
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newStrategyLeverageFixture(t)
			source, admission := seedRecoverableStrategySession(t, fixture, "BTCUSDT")
			operationID := fmt.Sprintf("launch-resume-mismatch-%s-%d", test.name, time.Now().UnixNano())
			operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
			operation.ResumeSessionID = source.SessionID
			test.mutate(&operation, fixture)
			if err := fixture.repo.BeginStrategyLaunch(
				fixture.ctx,
				operation,
				[]domain.TargetAdmission{admission},
			); err == nil {
				t.Fatal("mismatched Resume source unexpectedly acquired admissions")
			}
			var status int16
			var admissionState string
			if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
				SELECT session.status, admission.state
				FROM strategy_sessions session
				JOIN strategy_target_admissions admission
				  ON admission.session_id = session.session_id
				WHERE session.session_id = $1`, source.SessionID,
			).Scan(&status, &admissionState); err != nil {
				t.Fatalf("load rejected Resume source: %v", err)
			}
			if status != sessionStatusCode("recoverable") || admissionState != domain.TargetAdmissionStateActive {
				t.Fatalf("rejected Resume mutated source = status:%d admission:%q", status, admissionState)
			}
			var operationCount int
			if err := fixture.repo.db.QueryRowContext(fixture.ctx,
				`SELECT COUNT(*) FROM strategy_launch_operations WHERE operation_id = $1`, operationID,
			).Scan(&operationCount); err != nil {
				t.Fatalf("count rejected Resume operation: %v", err)
			}
			if operationCount != 0 {
				t.Fatalf("rejected Resume operation count = %d, want 0", operationCount)
			}
		})
	}
}

func TestBeginStrategyLaunchResumeRejectsNonResumableSourceStatus(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	source, admission := seedRecoverableStrategySession(t, fixture, "BTCUSDT")
	if _, err := fixture.repo.db.ExecContext(fixture.ctx, `
		UPDATE strategy_sessions
		SET status = $2, completed_at = NULL
		WHERE session_id = $1`, source.SessionID, sessionStatusCode("running")); err != nil {
		t.Fatalf("restore source Session to running: %v", err)
	}
	operationID := fmt.Sprintf("launch-resume-running-source-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	operation.ResumeSessionID = source.SessionID
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{admission},
	); err != ErrConflict {
		t.Fatalf("Resume from running source error = %v, want ErrConflict", err)
	}
	var status int16
	var admissionState string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT session.status, target.state
		FROM strategy_sessions session
		JOIN strategy_target_admissions target
		  ON target.session_id = session.session_id
		WHERE session.session_id = $1`, source.SessionID,
	).Scan(&status, &admissionState); err != nil {
		t.Fatalf("load rejected running Resume source: %v", err)
	}
	if status != sessionStatusCode("running") || admissionState != domain.TargetAdmissionStateActive {
		t.Fatalf("running Resume source mutated = status:%d admission:%q", status, admissionState)
	}
}

func TestBeginStrategyLaunchResumeAcceptsStoppedSourceAfterBindingValidation(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	source, admission := seedRecoverableStrategySession(t, fixture, "BTCUSDT")
	tx, err := fixture.repo.db.BeginTx(fixture.ctx, nil)
	if err != nil {
		t.Fatalf("begin stopped source transaction: %v", err)
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.ExecContext(fixture.ctx, `
		UPDATE strategy_sessions
		SET status = $2
		WHERE session_id = $1`, source.SessionID, sessionStatusCode("stopped")); err != nil {
		t.Fatalf("mark Resume source stopped: %v", err)
	}
	if err := releaseSessionTargetAdmissionsTx(fixture.ctx, tx, source.SessionID); err != nil {
		t.Fatalf("release stopped source admissions: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit stopped source state: %v", err)
	}

	operationID := fmt.Sprintf("launch-resume-stopped-source-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	operation.ResumeSessionID = source.SessionID
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{admission},
	); err != nil {
		t.Fatalf("begin Resume from stopped source: %v", err)
	}
	var sourceStatus int16
	var newAdmissionState string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT session.status, admission.state
		FROM strategy_sessions session
		JOIN strategy_target_admissions admission
		  ON admission.operation_id = $2
		WHERE session.session_id = $1`, source.SessionID, operationID,
	).Scan(&sourceStatus, &newAdmissionState); err != nil {
		t.Fatalf("load stopped Resume transition: %v", err)
	}
	if sourceStatus != sessionStatusCode("stopped") || newAdmissionState != domain.TargetAdmissionStateActive {
		t.Fatalf("stopped Resume = source:%d new admission:%q", sourceStatus, newAdmissionState)
	}
}

func TestBeginStrategyLaunchResumeRollsBackSourceReleaseOnNewAdmissionConflict(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	source, sourceAdmission := seedRecoverableStrategySession(t, fixture, "BTCUSDT")
	blockingOperationID := fmt.Sprintf("launch-resume-blocker-%d", time.Now().UnixNano())
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, blockingOperationID, fixture.portfolioTwo),
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueTwo, "ETHUSDT")},
	); err != nil {
		t.Fatalf("begin independent blocking launch: %v", err)
	}

	operationID := fmt.Sprintf("launch-resume-conflict-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	operation.ResumeSessionID = source.SessionID
	err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{
			sourceAdmission,
			strategyTargetAdmission(fixture, fixture.venueOne, "ETHUSDT"),
		},
	)
	if err != ErrConflict {
		t.Fatalf("conflicting Resume error = %v, want ErrConflict", err)
	}

	var status int16
	var admissionState string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT session.status, admission.state
		FROM strategy_sessions session
		JOIN strategy_target_admissions admission
		  ON admission.session_id = session.session_id
		WHERE session.session_id = $1`, source.SessionID,
	).Scan(&status, &admissionState); err != nil {
		t.Fatalf("load rolled-back Resume source: %v", err)
	}
	if status != sessionStatusCode("recoverable") || admissionState != domain.TargetAdmissionStateActive {
		t.Fatalf("conflicting Resume source = status:%d admission:%q", status, admissionState)
	}
	var operationCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_launch_operations WHERE operation_id = $1`, operationID,
	).Scan(&operationCount); err != nil {
		t.Fatalf("count rolled-back Resume operation: %v", err)
	}
	if operationCount != 0 {
		t.Fatalf("rolled-back Resume operation count = %d, want 0", operationCount)
	}
}

func TestRecoverExpiredStrategyLaunchesReleasesSafeJournal(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	now := time.Now().UTC()
	operationID := fmt.Sprintf("launch-expired-safe-%d", now.UnixNano())
	admission := strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")
	expiredAt := now.Add(-time.Minute)
	admission.LeaseExpiresAt = &expiredAt
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, operationID, fixture.portfolioOne),
		[]domain.TargetAdmission{admission},
	); err != nil {
		t.Fatalf("begin expired safe launch: %v", err)
	}

	recovered, err := fixture.repo.RecoverExpiredStrategyLaunches(fixture.ctx, now, 10)
	if err != nil {
		t.Fatalf("recover expired safe launch: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("recovered launches = %d, want 1", recovered)
	}

	var operationState, admissionState string
	var outboxCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT o.state, a.state,
		       (SELECT COUNT(*) FROM strategy_leverage_notification_outbox n
		        WHERE n.operation_id = o.operation_id)
		FROM strategy_launch_operations o
		JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
		WHERE o.operation_id = $1`, operationID,
	).Scan(&operationState, &admissionState, &outboxCount); err != nil {
		t.Fatalf("load safe lease recovery: %v", err)
	}
	if operationState != domain.StrategyLaunchStateFailed ||
		admissionState != domain.TargetAdmissionStateReleased || outboxCount != 0 {
		t.Fatalf(
			"safe lease recovery = operation:%q admission:%q outbox:%d",
			operationState, admissionState, outboxCount,
		)
	}
}

func TestRecoverExpiredStrategyLaunchesQuarantinesAmbiguousJournal(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	now := time.Now().UTC()
	operationID := fmt.Sprintf("launch-expired-ambiguous-%d", now.UnixNano())
	admission := strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")
	expiredAt := now.Add(-time.Minute)
	admission.LeaseExpiresAt = &expiredAt
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, operationID, fixture.portfolioOne),
		[]domain.TargetAdmission{
			admission,
			strategyTargetAdmission(fixture, fixture.venueOne, "ETHUSDT"),
		},
	); err != nil {
		t.Fatalf("begin expired ambiguous launch: %v", err)
	}
	previous := int32(3)
	if err := fixture.repo.RecordLeverageAttempt(fixture.ctx, domain.LeverageApplyAttempt{
		OperationID: operationID, Ordinal: 0, VenueID: fixture.venueOne.VenueID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
		Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT",
		PreviousLeverage: &previous, TargetLeverage: 5,
		ApplyStatus:    domain.LeverageApplyStatusPending,
		RollbackStatus: domain.LeverageRollbackStatusPending,
	}); err != nil {
		t.Fatalf("record ambiguous leverage attempt: %v", err)
	}

	recovered, err := fixture.repo.RecoverExpiredStrategyLaunches(fixture.ctx, now, 10)
	if err != nil {
		t.Fatalf("recover expired ambiguous launch: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("recovered launches = %d, want 1", recovered)
	}

	var operationState, admissionState, eventStatus string
	var symbols []string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT o.state, a.state, n.status, n.affected_symbols
		FROM strategy_launch_operations o
		JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
		JOIN strategy_leverage_notification_outbox n ON n.operation_id = o.operation_id
		WHERE o.operation_id = $1`, operationID,
	).Scan(&operationState, &admissionState, &eventStatus, pq.Array(&symbols)); err != nil {
		t.Fatalf("load ambiguous lease recovery: %v", err)
	}
	if operationState != domain.StrategyLaunchStateRecoveryRequired ||
		admissionState != domain.TargetAdmissionStateRecoveryRequired ||
		eventStatus != domain.StrategyLeverageNotificationPending ||
		len(symbols) != 1 || symbols[0] != "BTCUSDT" {
		t.Fatalf(
			"ambiguous lease recovery = operation:%q admission:%q event:%q symbols:%v",
			operationState, admissionState, eventStatus, symbols,
		)
	}

	recovered, err = fixture.repo.RecoverExpiredStrategyLaunches(fixture.ctx, now, 10)
	if err != nil || recovered != 0 {
		t.Fatalf("repeat expired recovery = count:%d err:%v, want 0/nil", recovered, err)
	}
}

func TestCommitStrategyLaunchPersistsAndReloadsTargetFactsOnEverySessionReadPath(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("launch-commit-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	intents := []domain.TargetAdmission{
		strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT"),
		strategyTargetAdmission(fixture, fixture.venueOne, "ETHUSDT"),
		strategyTargetAdmission(fixture, fixture.venueOne, "ZECUSDT"),
	}
	if err := fixture.repo.BeginStrategyLaunch(fixture.ctx, operation, intents); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}

	previousBTC, confirmedBTC := int32(3), int32(5)
	previousETH, confirmedETH := int32(4), int32(10)
	previousZEC, confirmedZEC := int32(6), int32(8)
	for _, attempt := range []domain.LeverageApplyAttempt{
		{
			OperationID: operationID, Ordinal: 0, VenueID: fixture.venueOne.VenueID,
			Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
			Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT",
			PreviousLeverage: &previousBTC, TargetLeverage: 5, ConfirmedLeverage: &confirmedBTC,
			ApplyStatus: domain.LeverageApplyStatusConfirmed,
		},
		{
			OperationID: operationID, Ordinal: 1, VenueID: fixture.venueOne.VenueID,
			Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
			Market: domain.MarketPerpetualFutures, Symbol: "ETHUSDT",
			PreviousLeverage: &previousETH, TargetLeverage: 10, ConfirmedLeverage: &confirmedETH,
			ApplyStatus: domain.LeverageApplyStatusConfirmed,
		},
		{
			OperationID: operationID, Ordinal: 2, VenueID: fixture.venueOne.VenueID,
			Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
			Market: domain.MarketPerpetualFutures, Symbol: "ZECUSDT",
			PreviousLeverage: &previousZEC, TargetLeverage: 8, ConfirmedLeverage: &confirmedZEC,
			ApplyStatus: domain.LeverageApplyStatusConfirmed,
		},
	} {
		if err := fixture.repo.RecordLeverageAttempt(fixture.ctx, attempt); err != nil {
			t.Fatalf("record leverage attempt %d: %v", attempt.Ordinal, err)
		}
	}

	confirmedAt := time.Now().UTC()
	facts := []domain.SessionTargetFact{
		{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "ZECUSDT", EffectiveLeverage: 8, LeverageSource: "order_target",
			PreviousLeverage: &previousZEC, ConfirmedLeverage: 8, ConfirmedAt: confirmedAt,
			RequiredMarginMode: "isolated", ConfirmedMarginMode: "isolated",
			RequiredPositionMode: "hedge", ConfirmedPositionMode: "hedge",
		},
		{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
			PreviousLeverage: &previousBTC, ConfirmedLeverage: 5, ConfirmedAt: confirmedAt,
			RequiredMarginMode: "isolated", ConfirmedMarginMode: "isolated",
			RequiredPositionMode: "hedge", ConfirmedPositionMode: "hedge",
		},
		{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "ETHUSDT", EffectiveLeverage: 10, LeverageSource: "order_target",
			PreviousLeverage: &previousETH, ConfirmedLeverage: 10, ConfirmedAt: confirmedAt,
			RequiredMarginMode: "isolated", ConfirmedMarginMode: "isolated",
			RequiredPositionMode: "hedge", ConfirmedPositionMode: "hedge",
		},
	}
	if err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
		facts,
		nil,
	); err != nil {
		t.Fatalf("commit strategy launch: %v", err)
	}

	got, err := fixture.repo.GetSession(fixture.ctx, operation.SessionID, fixture.user.ID)
	if err != nil {
		t.Fatalf("get committed Session: %v", err)
	}
	if got.Status != "pending" {
		t.Fatalf("committed Session status = %q, want pending", got.Status)
	}
	if got.LaunchOperationID != operationID {
		t.Fatalf("committed Session launch operation = %q, want %q", got.LaunchOperationID, operationID)
	}
	assertTargetFacts := func(readPath string, sessions []domain.StrategySession) {
		t.Helper()
		var session *domain.StrategySession
		for index := range sessions {
			if sessions[index].SessionID == operation.SessionID {
				session = &sessions[index]
				break
			}
		}
		if session == nil {
			t.Fatalf("%s did not return committed Session %q", readPath, operation.SessionID)
		}
		if len(session.TargetFacts) != 3 ||
			session.TargetFacts[0].Symbol != "BTCUSDT" ||
			session.TargetFacts[1].Symbol != "ETHUSDT" ||
			session.TargetFacts[2].Symbol != "ZECUSDT" {
			t.Fatalf("%s Session target facts = %+v", readPath, session.TargetFacts)
		}
		for _, fact := range session.TargetFacts {
			if fact.RequiredMarginMode != "isolated" || fact.ConfirmedMarginMode != "isolated" ||
				fact.RequiredPositionMode != "hedge" || fact.ConfirmedPositionMode != "hedge" {
				t.Fatalf("%s reloaded Session target fact modes = %+v", readPath, fact)
			}
		}
	}
	assertTargetFacts("GetSession", []domain.StrategySession{got})

	listed, err := fixture.repo.ListSessions(fixture.ctx, fixture.portfolioOne, fixture.user.ID, 50, 0)
	if err != nil {
		t.Fatalf("list committed Sessions: %v", err)
	}
	assertTargetFacts("ListSessions", listed)

	paged, _, err := fixture.repo.ListSessionsPage(fixture.ctx, SessionListFilter{
		PortfolioID: fixture.portfolioOne,
		UserID:      fixture.user.ID,
		Limit:       50,
	})
	if err != nil {
		t.Fatalf("list committed Sessions page: %v", err)
	}
	assertTargetFacts("ListSessionsPage", paged)

	if err := fixture.repo.UpdateSession(
		fixture.ctx, operation.SessionID, "running", 0, "", "runtime-strategy-leverage",
	); err != nil {
		t.Fatalf("mark committed Session running: %v", err)
	}
	running, err := fixture.repo.ListRunningSessions(fixture.ctx, "runtime-strategy-leverage")
	if err != nil {
		t.Fatalf("list running Sessions: %v", err)
	}
	assertTargetFacts("ListRunningSessions", running)

	var operationState string
	var holderCount, attemptCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT state FROM strategy_launch_operations WHERE operation_id = $1`, operationID,
	).Scan(&operationState); err != nil {
		t.Fatalf("load committed operation: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT COUNT(*) FROM strategy_target_admissions
		WHERE operation_id = $1 AND session_id = $2 AND state = 'active'`,
		operationID, operation.SessionID).Scan(&holderCount); err != nil {
		t.Fatalf("count transferred holders: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_leverage_apply_attempts WHERE operation_id = $1`, operationID,
	).Scan(&attemptCount); err != nil {
		t.Fatalf("count apply attempts: %v", err)
	}
	if operationState != domain.StrategyLaunchStateCommitted || holderCount != 3 || attemptCount != 3 {
		t.Fatalf("commit journal = state:%q holders:%d attempts:%d", operationState, holderCount, attemptCount)
	}
}

func TestCommitStrategyLaunchRejectsInvalidTargetFactModes(t *testing.T) {
	tests := []struct {
		name            string
		requiredMargin  string
		confirmedMargin string
		requiredMode    string
		confirmedMode   string
		constraint      string
	}{
		{name: "required margin", requiredMargin: "portfolio", confirmedMargin: "cross", requiredMode: "one_way", confirmedMode: "one_way", constraint: "chk_strategy_session_target_facts_required_margin_mode"},
		{name: "confirmed margin", requiredMargin: "cross", confirmedMargin: "portfolio", requiredMode: "one_way", confirmedMode: "one_way", constraint: "chk_strategy_session_target_facts_confirmed_margin_mode"},
		{name: "required position", requiredMargin: "cross", confirmedMargin: "cross", requiredMode: "dual", confirmedMode: "one_way", constraint: "chk_strategy_session_target_facts_required_position_mode"},
		{name: "confirmed position", requiredMargin: "cross", confirmedMargin: "cross", requiredMode: "one_way", confirmedMode: "dual", constraint: "chk_strategy_session_target_facts_confirmed_position_mode"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newStrategyLeverageFixture(t)
			operationID := fmt.Sprintf("launch-invalid-mode-%d", time.Now().UnixNano())
			operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
			if err := fixture.repo.BeginStrategyLaunch(
				fixture.ctx,
				operation,
				[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
			); err != nil {
				t.Fatalf("begin strategy launch: %v", err)
			}

			err := fixture.repo.CommitStrategyLaunch(
				fixture.ctx,
				operationID,
				strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
				[]domain.SessionTargetFact{{
					VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
					Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
					Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
					ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
					RequiredMarginMode: tt.requiredMargin, ConfirmedMarginMode: tt.confirmedMargin,
					RequiredPositionMode: tt.requiredMode, ConfirmedPositionMode: tt.confirmedMode,
				}},
				nil,
			)
			if err == nil {
				t.Fatal("commit with invalid target fact mode = nil, want database constraint error")
			}
			var pqErr *pq.Error
			if !errors.As(err, &pqErr) || pqErr.Code != "23514" || pqErr.Constraint != tt.constraint {
				t.Fatalf("invalid target fact mode error = %v, want check constraint %q", err, tt.constraint)
			}

			var sessionCount int
			if err := fixture.repo.db.QueryRowContext(fixture.ctx,
				`SELECT COUNT(*) FROM strategy_sessions WHERE session_id = $1`, operation.SessionID,
			).Scan(&sessionCount); err != nil {
				t.Fatalf("count rolled-back Session: %v", err)
			}
			if sessionCount != 0 {
				t.Fatalf("invalid mode commit persisted %d Sessions, want 0", sessionCount)
			}
		})
	}
}

func TestCommitStrategyLaunchSpotOnlyPersistsNoFuturesFacts(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("launch-spot-only-%d", time.Now().UnixNano())
	spotVenue, err := fixture.repo.CreateVenue(fixture.ctx, domain.Venue{
		UserID: fixture.user.ID, PortfolioID: &fixture.portfolioOne,
		Exchange: domain.ExchangeBinance, Market: domain.MarketSpot,
		Environment: domain.EnvironmentDemo, Status: domain.VenueStatusActive,
		DisplayName: "atomic-spot-venue", APIKey: operationID + "-key",
		CredentialInfo: operationID + "-secret", CredentialKeyVersion: "test",
		CredentialFingerprint: operationID + "-fingerprint",
	})
	if err != nil {
		t.Fatalf("create Spot venue: %v", err)
	}
	t.Cleanup(func() {
		_, _ = fixture.repo.db.ExecContext(context.Background(), `DELETE FROM venues WHERE venue_id=$1`, spotVenue.VenueID)
	})
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(fixture.ctx, operation, nil); err != nil {
		t.Fatalf("begin Spot-only launch: %v", err)
	}
	session := strategyLaunchSession(fixture, operationID, fixture.portfolioOne)
	capturedAt := time.Now().UTC()
	snapshotID := operation.SessionID + "-spot-facts"
	spotFacts := []orderrisk.StoredSpotRiskFact{{
		SnapshotID: snapshotID, SessionID: operation.SessionID,
		PortfolioID: fixture.portfolioOne, VenueID: spotVenue.VenueID, UserID: fixture.user.ID,
		Exchange: int32(domain.ExchangeBinance), Environment: int32(domain.EnvironmentDemo),
		Market: int32(domain.MarketSpot), Symbol: "BTCUSDT", CapturedAt: capturedAt,
		Facts: orderrisk.SpotRiskFacts{
			SnapshotID: snapshotID, CapturedAt: capturedAt, OrderTarget: true,
			Metadata: adapter.SpotSymbolRule{
				Symbol: "BTCUSDT", Status: "TRADING", BaseAsset: "BTC", QuoteAsset: "USDT",
				SpotTradingAllowed: true, OrderTypes: []string{"MARKET"},
			},
		},
	}}
	if err := fixture.repo.CommitStrategyLaunch(fixture.ctx, operationID, session, nil, spotFacts); err != nil {
		t.Fatalf("commit Spot-only launch: %v", err)
	}

	got, err := fixture.repo.GetSession(fixture.ctx, operation.SessionID, fixture.user.ID)
	if err != nil {
		t.Fatalf("read Spot-only Session: %v", err)
	}
	if len(got.TargetFacts) != 0 {
		t.Fatalf("Spot-only coordinated Session facts = %+v, want none", got.TargetFacts)
	}
	stored, err := fixture.repo.LoadSpotRiskFact(fixture.ctx, snapshotID)
	if err != nil {
		t.Fatalf("load atomic Spot facts: %v", err)
	}
	if stored.SessionID != operation.SessionID || stored.VenueID != spotVenue.VenueID || stored.Symbol != "BTCUSDT" {
		t.Fatalf("atomic Spot facts = %+v", stored)
	}
}

func TestCommitStrategyLaunchRollsBackSessionWhenFactsFail(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("launch-atomic-failure-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
	); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}

	invalidFacts := []domain.SessionTargetFact{{
		VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
		Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "invalid-source",
		ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
		RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
		RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
	}}
	err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		strategyLaunchSession(fixture, operationID, fixture.portfolioOne),
		invalidFacts,
		nil,
	)
	if err == nil {
		t.Fatal("commit with invalid fact = nil, want database constraint error")
	}

	var sessionCount, ownedHolderCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_sessions WHERE session_id = $1`, operation.SessionID,
	).Scan(&sessionCount); err != nil {
		t.Fatalf("count rolled-back Session: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT COUNT(*) FROM strategy_target_admissions
		WHERE operation_id = $1 AND session_id IS NULL AND state = 'active'`, operationID,
	).Scan(&ownedHolderCount); err != nil {
		t.Fatalf("count retained operation holders: %v", err)
	}
	if sessionCount != 0 || ownedHolderCount != 1 {
		t.Fatalf("failed commit = Sessions:%d operation holders:%d, want 0/1", sessionCount, ownedHolderCount)
	}
}

func TestCommitStrategyLaunchRejectsRuntimeOwnershipMismatchWithoutMutation(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("launch-runtime-mismatch-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		operation,
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")},
	); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}

	session := strategyLaunchSession(fixture, operationID, fixture.portfolioOne)
	session.RuntimeID = "different-runtime"
	err := fixture.repo.CommitStrategyLaunch(
		fixture.ctx,
		operationID,
		session,
		[]domain.SessionTargetFact{{
			VenueID: fixture.venueOne.VenueID, Exchange: domain.ExchangeBinance,
			Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
			Symbol: "BTCUSDT", EffectiveLeverage: 5, LeverageSource: "strategy_default",
			ConfirmedLeverage: 5, ConfirmedAt: time.Now().UTC(),
			RequiredMarginMode: "cross", ConfirmedMarginMode: "cross",
			RequiredPositionMode: "one_way", ConfirmedPositionMode: "one_way",
		}},
		nil,
	)
	if err != ErrConflict {
		t.Fatalf("runtime ownership mismatch error = %v, want ErrConflict", err)
	}

	var sessionCount, factCount int
	var operationState, persistedRuntime, admissionState string
	var holderSessionID *string
	var leaseExpiresAt *time.Time
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT state, runtime_id
		FROM strategy_launch_operations
		WHERE operation_id = $1`, operationID,
	).Scan(&operationState, &persistedRuntime); err != nil {
		t.Fatalf("load unchanged operation: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT state, session_id, lease_expires_at
		FROM strategy_target_admissions
		WHERE operation_id = $1`, operationID,
	).Scan(&admissionState, &holderSessionID, &leaseExpiresAt); err != nil {
		t.Fatalf("load unchanged admission: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_sessions WHERE session_id = $1`, operation.SessionID,
	).Scan(&sessionCount); err != nil {
		t.Fatalf("count Sessions after runtime mismatch: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_session_target_facts WHERE session_id = $1`, operation.SessionID,
	).Scan(&factCount); err != nil {
		t.Fatalf("count facts after runtime mismatch: %v", err)
	}
	if operationState != domain.StrategyLaunchStateApplying ||
		persistedRuntime != operation.RuntimeID ||
		admissionState != domain.TargetAdmissionStateActive ||
		holderSessionID != nil || leaseExpiresAt == nil || sessionCount != 0 || factCount != 0 {
		t.Fatalf(
			"runtime mismatch mutation = operation:%q runtime:%q admission:%q holder:%v lease:%v sessions:%d facts:%d",
			operationState, persistedRuntime, admissionState, holderSessionID,
			leaseExpiresAt, sessionCount, factCount,
		)
	}
}

func TestFailStrategyLaunchReleasesAdmissionsAndRetainsAudit(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	seed := time.Now().UnixNano()
	operationID := fmt.Sprintf("launch-failed-released-%d", seed)
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	admission := strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")
	if err := fixture.repo.BeginStrategyLaunch(fixture.ctx, operation, []domain.TargetAdmission{admission}); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	previous := int32(3)
	if err := fixture.repo.RecordLeverageAttempt(fixture.ctx, domain.LeverageApplyAttempt{
		OperationID: operationID, Ordinal: 0, VenueID: fixture.venueOne.VenueID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
		Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT",
		PreviousLeverage: &previous, TargetLeverage: 5,
		ApplyStatus:    domain.LeverageApplyStatusSetFailed,
		ApplyErrorCode: "LEVERAGE_SET_FAILED", ApplyErrorMessage: "test failure",
		RollbackStatus: domain.LeverageRollbackStatusRolledBack,
	}); err != nil {
		t.Fatalf("record failed attempt: %v", err)
	}
	if err := fixture.repo.FailStrategyLaunch(fixture.ctx, operationID, domain.StrategyLaunchOperation{
		State:               domain.StrategyLaunchStateFailed,
		PrimaryErrorCode:    "LEVERAGE_SET_FAILED",
		PrimaryErrorMessage: "test failure",
	}, true); err != nil {
		t.Fatalf("fail strategy launch: %v", err)
	}

	var operationState, admissionState string
	var attemptCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT state FROM strategy_launch_operations WHERE operation_id = $1`, operationID,
	).Scan(&operationState); err != nil {
		t.Fatalf("load failed operation: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT state FROM strategy_target_admissions WHERE operation_id = $1`, operationID,
	).Scan(&admissionState); err != nil {
		t.Fatalf("load released admission: %v", err)
	}
	if err := fixture.repo.db.QueryRowContext(fixture.ctx,
		`SELECT COUNT(*) FROM strategy_leverage_apply_attempts WHERE operation_id = $1`, operationID,
	).Scan(&attemptCount); err != nil {
		t.Fatalf("count retained attempts: %v", err)
	}
	if operationState != domain.StrategyLaunchStateFailed || admissionState != domain.TargetAdmissionStateReleased || attemptCount != 1 {
		t.Fatalf("failed audit = operation:%q admission:%q attempts:%d", operationState, admissionState, attemptCount)
	}

	retryID := fmt.Sprintf("launch-retry-released-%d", seed)
	if err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, retryID, fixture.portfolioOne),
		[]domain.TargetAdmission{admission},
	); err != nil {
		t.Fatalf("reuse after successful rollback release: %v", err)
	}
}

func TestFailStrategyLaunchKeepsRecoveryAdmissionBlockingReuse(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	seed := time.Now().UnixNano()
	operationID := fmt.Sprintf("launch-recovery-required-%d", seed)
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	admission := strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")
	if err := fixture.repo.BeginStrategyLaunch(fixture.ctx, operation, []domain.TargetAdmission{admission}); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	if err := fixture.repo.RecordLeverageAttempt(fixture.ctx, domain.LeverageApplyAttempt{
		OperationID: operationID, Ordinal: 0, VenueID: fixture.venueOne.VenueID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
		Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT", TargetLeverage: 5,
		ApplyStatus:          domain.LeverageApplyStatusConfirmed,
		RollbackStatus:       domain.LeverageRollbackStatusFailed,
		RollbackErrorCode:    "LEVERAGE_ROLLBACK_FAILED",
		RollbackErrorMessage: "test rollback failure",
	}); err != nil {
		t.Fatalf("record rollback failure: %v", err)
	}
	if err := fixture.repo.FailStrategyLaunch(fixture.ctx, operationID, domain.StrategyLaunchOperation{
		State:               domain.StrategyLaunchStateRecoveryRequired,
		PrimaryErrorCode:    "LEVERAGE_ROLLBACK_FAILED",
		PrimaryErrorMessage: "test rollback failure",
	}, false); err != nil {
		t.Fatalf("mark launch recovery required: %v", err)
	}

	var operationState, admissionState, recoveryCode string
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT o.state, a.state, a.recovery_error_code
		FROM strategy_launch_operations o
		JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
		WHERE o.operation_id = $1`, operationID,
	).Scan(&operationState, &admissionState, &recoveryCode); err != nil {
		t.Fatalf("load recovery-required holder: %v", err)
	}
	if operationState != domain.StrategyLaunchStateRecoveryRequired ||
		admissionState != domain.TargetAdmissionStateRecoveryRequired ||
		recoveryCode != "LEVERAGE_ROLLBACK_FAILED" {
		t.Fatalf("recovery audit = operation:%q admission:%q code:%q", operationState, admissionState, recoveryCode)
	}

	retryID := fmt.Sprintf("launch-retry-blocked-%d", seed)
	err := fixture.repo.BeginStrategyLaunch(
		fixture.ctx,
		strategyLaunchOperation(fixture, retryID, fixture.portfolioTwo),
		[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueTwo, "BTCUSDT")},
	)
	if err != ErrConflict {
		t.Fatalf("recovery-required admission reuse error = %v, want ErrConflict", err)
	}
}

func TestFailStrategyLaunchWithNotificationAtomicallyPersistsRecoveryAndDeduplicatedOutbox(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("launch-recovery-outbox-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	admission := strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")
	if err := fixture.repo.BeginStrategyLaunch(fixture.ctx, operation, []domain.TargetAdmission{admission}); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	previous := int32(3)
	if err := fixture.repo.RecordLeverageAttempt(fixture.ctx, domain.LeverageApplyAttempt{
		OperationID: operationID, Ordinal: 0, VenueID: fixture.venueOne.VenueID,
		Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
		Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT",
		PreviousLeverage: &previous, TargetLeverage: 5,
		ApplyStatus:    domain.LeverageApplyStatusConfirmed,
		RollbackStatus: domain.LeverageRollbackStatusFailed,
	}); err != nil {
		t.Fatalf("record rollback failure: %v", err)
	}
	event := domain.StrategyLeverageNotification{
		DedupeKey: operationID, OperationID: operationID,
		UserID: fixture.user.ID, PortfolioID: fixture.portfolioOne,
		EventType:       "strategy.leverage_rollback_failed",
		AffectedSymbols: []string{"BTCUSDT", "ETHUSDT"},
	}
	result := domain.StrategyLaunchOperation{
		State:               domain.StrategyLaunchStateRecoveryRequired,
		PrimaryErrorCode:    "LEVERAGE_ROLLBACK_FAILED",
		PrimaryErrorMessage: "Futures leverage rollback could not be confirmed",
	}
	for call := 0; call < 2; call++ {
		if err := fixture.repo.FailStrategyLaunchWithNotification(fixture.ctx, operationID, result, event); err != nil {
			t.Fatalf("persist recovery/outbox call %d: %v", call+1, err)
		}
	}

	var operationState, admissionState, dedupeKey, storedOperation, eventType, status string
	var userID, portfolioID int64
	var symbols []string
	var outboxCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT o.state, a.state, n.dedupe_key, n.operation_id, n.user_id,
		       n.portfolio_id, n.event_type, n.affected_symbols, n.status,
		       (SELECT COUNT(*) FROM strategy_leverage_notification_outbox WHERE operation_id = $1)
		FROM strategy_launch_operations o
		JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
		JOIN strategy_leverage_notification_outbox n ON n.operation_id = o.operation_id
		WHERE o.operation_id = $1`, operationID,
	).Scan(&operationState, &admissionState, &dedupeKey, &storedOperation, &userID,
		&portfolioID, &eventType, pq.Array(&symbols), &status, &outboxCount); err != nil {
		t.Fatalf("load atomic recovery/outbox: %v", err)
	}
	if operationState != domain.StrategyLaunchStateRecoveryRequired ||
		admissionState != domain.TargetAdmissionStateRecoveryRequired ||
		dedupeKey != operationID || storedOperation != operationID ||
		userID != fixture.user.ID || portfolioID != fixture.portfolioOne ||
		eventType != "strategy.leverage_rollback_failed" ||
		fmt.Sprint(symbols) != fmt.Sprint([]string{"BTCUSDT", "ETHUSDT"}) ||
		status != domain.StrategyLeverageNotificationPending || outboxCount != 1 {
		t.Fatalf("atomic recovery/outbox = state:%q admission:%q key:%q operation:%q user:%d portfolio:%d event:%q symbols:%v status:%q count:%d",
			operationState, admissionState, dedupeKey, storedOperation, userID, portfolioID, eventType, symbols, status, outboxCount)
	}

	now := time.Now().UTC()
	claimed, err := fixture.repo.ClaimStrategyLeverageNotification(fixture.ctx, operationID, now, now.Add(-time.Minute))
	if err != nil || claimed.Status != domain.StrategyLeverageNotificationDelivering ||
		claimed.ClaimToken == "" || claimed.AttemptCount != 1 {
		t.Fatalf("first outbox claim = %+v err:%v", claimed, err)
	}
	if _, err := fixture.repo.ClaimStrategyLeverageNotification(fixture.ctx, operationID, now, now.Add(-time.Minute)); err != ErrNotFound {
		t.Fatalf("concurrent claim error = %v, want ErrNotFound", err)
	}
	retryAt := now.Add(time.Minute)
	if err := fixture.repo.CompleteStrategyLeverageNotification(fixture.ctx, operationID, claimed.ClaimToken, false, "notification delivery failed", retryAt, now); err != nil {
		t.Fatalf("record outbox retry: %v", err)
	}
	if _, err := fixture.repo.ClaimStrategyLeverageNotification(fixture.ctx, operationID, now, now.Add(-time.Minute)); err != ErrNotFound {
		t.Fatalf("early retry claim error = %v, want ErrNotFound", err)
	}
	claimed, err = fixture.repo.ClaimStrategyLeverageNotification(fixture.ctx, operationID, retryAt, retryAt.Add(-time.Minute))
	if err != nil || claimed.AttemptCount != 2 {
		t.Fatalf("due retry claim = %+v err:%v", claimed, err)
	}
	if err := fixture.repo.CompleteStrategyLeverageNotification(fixture.ctx, operationID, claimed.ClaimToken, true, "", retryAt, retryAt); err != nil {
		t.Fatalf("complete outbox delivery: %v", err)
	}
	if _, err := fixture.repo.ClaimStrategyLeverageNotification(fixture.ctx, operationID, retryAt.Add(time.Hour), retryAt); err != ErrNotFound {
		t.Fatalf("delivered event claim error = %v, want ErrNotFound", err)
	}
}

func TestFailStrategyLaunchWithNotificationRejectsInvalidEventWithoutRecoveryMutation(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)
	operationID := fmt.Sprintf("launch-invalid-outbox-%d", time.Now().UnixNano())
	operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
	if err := fixture.repo.BeginStrategyLaunch(fixture.ctx, operation, []domain.TargetAdmission{
		strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT"),
	}); err != nil {
		t.Fatalf("begin strategy launch: %v", err)
	}
	err := fixture.repo.FailStrategyLaunchWithNotification(fixture.ctx, operationID, domain.StrategyLaunchOperation{
		State:            domain.StrategyLaunchStateRecoveryRequired,
		PrimaryErrorCode: "LEVERAGE_ROLLBACK_FAILED",
	}, domain.StrategyLeverageNotification{
		DedupeKey: operationID, OperationID: operationID,
		UserID: fixture.user.ID, PortfolioID: fixture.portfolioOne,
		EventType: "strategy.leverage_rollback_failed",
	})
	if err != ErrConflict {
		t.Fatalf("invalid outbox error = %v, want ErrConflict", err)
	}
	var operationState, admissionState string
	var outboxCount int
	if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
		SELECT o.state, a.state,
		       (SELECT COUNT(*) FROM strategy_leverage_notification_outbox WHERE operation_id = $1)
		FROM strategy_launch_operations o
		JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
		WHERE o.operation_id = $1`, operationID,
	).Scan(&operationState, &admissionState, &outboxCount); err != nil {
		t.Fatalf("load unmodified launch: %v", err)
	}
	if operationState != domain.StrategyLaunchStateApplying || admissionState != domain.TargetAdmissionStateActive || outboxCount != 0 {
		t.Fatalf("invalid event mutation = operation:%q admission:%q outbox:%d", operationState, admissionState, outboxCount)
	}
}

func TestFailStrategyLaunchReleasesOnlySafePersistedRollbackStatuses(t *testing.T) {
	for _, test := range []struct {
		name             string
		applyStatus      string
		rollbackStatus   string
		wantOperation    string
		wantAdmission    string
		wantReleased     bool
		wantRecoveryCode string
	}{
		{
			name:        "unchanged target needs no rollback",
			applyStatus: domain.LeverageApplyStatusUnchanged, rollbackStatus: domain.LeverageRollbackStatusNotRequired,
			wantOperation: domain.StrategyLaunchStateFailed, wantAdmission: domain.TargetAdmissionStateReleased,
			wantReleased: true,
		},
		{
			name:        "confirmed rollback is safe",
			applyStatus: domain.LeverageApplyStatusConfirmed, rollbackStatus: domain.LeverageRollbackStatusRolledBack,
			wantOperation: domain.StrategyLaunchStateFailed, wantAdmission: domain.TargetAdmissionStateReleased,
			wantReleased: true,
		},
		{
			name:        "pending rollback is unsafe",
			applyStatus: domain.LeverageApplyStatusConfirmed, rollbackStatus: domain.LeverageRollbackStatusPending,
			wantOperation: domain.StrategyLaunchStateRecoveryRequired, wantAdmission: domain.TargetAdmissionStateRecoveryRequired,
			wantRecoveryCode: "PRIMARY_LAUNCH_FAILURE",
		},
		{
			name:        "unknown rollback is unsafe",
			applyStatus: domain.LeverageApplyStatusConfirmed, rollbackStatus: domain.LeverageRollbackStatusUnknown,
			wantOperation: domain.StrategyLaunchStateRecoveryRequired, wantAdmission: domain.TargetAdmissionStateRecoveryRequired,
			wantRecoveryCode: "PRIMARY_LAUNCH_FAILURE",
		},
		{
			name:        "failed rollback overrides caller release",
			applyStatus: domain.LeverageApplyStatusConfirmed, rollbackStatus: domain.LeverageRollbackStatusFailed,
			wantOperation: domain.StrategyLaunchStateRecoveryRequired, wantAdmission: domain.TargetAdmissionStateRecoveryRequired,
			wantRecoveryCode: "PRIMARY_LAUNCH_FAILURE",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newStrategyLeverageFixture(t)
			operationID := fmt.Sprintf("launch-authoritative-release-%d", time.Now().UnixNano())
			operation := strategyLaunchOperation(fixture, operationID, fixture.portfolioOne)
			admission := strategyTargetAdmission(fixture, fixture.venueOne, "BTCUSDT")
			if err := fixture.repo.BeginStrategyLaunch(
				fixture.ctx,
				operation,
				[]domain.TargetAdmission{admission},
			); err != nil {
				t.Fatalf("begin strategy launch: %v", err)
			}
			if err := fixture.repo.RecordLeverageAttempt(fixture.ctx, domain.LeverageApplyAttempt{
				OperationID: operationID, Ordinal: 0, VenueID: fixture.venueOne.VenueID,
				Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
				Market: domain.MarketPerpetualFutures, Symbol: "BTCUSDT", TargetLeverage: 5,
				ApplyStatus: test.applyStatus, RollbackStatus: test.rollbackStatus,
			}); err != nil {
				t.Fatalf("record leverage attempt: %v", err)
			}

			if err := fixture.repo.FailStrategyLaunch(fixture.ctx, operationID, domain.StrategyLaunchOperation{
				State:               domain.StrategyLaunchStateFailed,
				PrimaryErrorCode:    "PRIMARY_LAUNCH_FAILURE",
				PrimaryErrorMessage: "synthetic launch failure",
			}, true); err != nil {
				t.Fatalf("fail strategy launch with caller release: %v", err)
			}

			var operationState, admissionState, recoveryCode string
			var releasedAt *time.Time
			if err := fixture.repo.db.QueryRowContext(fixture.ctx, `
				SELECT o.state, a.state, a.recovery_error_code, a.released_at
				FROM strategy_launch_operations o
				JOIN strategy_target_admissions a ON a.operation_id = o.operation_id
				WHERE o.operation_id = $1`, operationID,
			).Scan(&operationState, &admissionState, &recoveryCode, &releasedAt); err != nil {
				t.Fatalf("load authoritative release result: %v", err)
			}
			if operationState != test.wantOperation || admissionState != test.wantAdmission ||
				(releasedAt != nil) != test.wantReleased || recoveryCode != test.wantRecoveryCode {
				t.Fatalf(
					"authoritative release = operation:%q admission:%q released:%v recovery:%q",
					operationState, admissionState, releasedAt, recoveryCode,
				)
			}

			if test.rollbackStatus == domain.LeverageRollbackStatusFailed {
				retryID := fmt.Sprintf("launch-authoritative-release-retry-%d", time.Now().UnixNano())
				err := fixture.repo.BeginStrategyLaunch(
					fixture.ctx,
					strategyLaunchOperation(fixture, retryID, fixture.portfolioTwo),
					[]domain.TargetAdmission{strategyTargetAdmission(fixture, fixture.venueTwo, "BTCUSDT")},
				)
				if err != ErrConflict {
					t.Fatalf("rollback-failed holder reuse error = %v, want ErrConflict", err)
				}
			}
		})
	}
}

func TestVenueRouteMetaIncludesCredentialFingerprint(t *testing.T) {
	fixture := newStrategyLeverageFixture(t)

	byRoute, err := fixture.repo.ResolveVenueRouteMeta(
		fixture.ctx,
		fixture.portfolioOne,
		domain.ExchangeBinance,
		domain.MarketPerpetualFutures,
	)
	if err != nil {
		t.Fatalf("resolve route metadata: %v", err)
	}
	byVenue, err := fixture.repo.ResolveVenueRouteMetaByVenue(
		fixture.ctx,
		fixture.portfolioOne,
		fixture.venueOne.VenueID,
		domain.ExchangeBinance,
		domain.EnvironmentDemo,
		domain.MarketPerpetualFutures,
	)
	if err != nil {
		t.Fatalf("resolve venue metadata: %v", err)
	}
	if byRoute.CredentialFingerprint != fixture.fingerprint || byVenue.CredentialFingerprint != fixture.fingerprint {
		t.Fatalf("route fingerprints = %q/%q", byRoute.CredentialFingerprint, byVenue.CredentialFingerprint)
	}
}
