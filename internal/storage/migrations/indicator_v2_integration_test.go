package migrations_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
)

var portfolioBaselineDatabasePattern = regexp.MustCompile(
	`^hushine_portfolio_baseline_[a-z0-9_]+$`,
)

func TestPortfolioBaselineFreshBootstrapIsCompleteAndIdempotent(t *testing.T) {
	db := newPortfolioBaselineDatabase(t)
	ctx := context.Background()

	applyPortfolioBaselines(t, ctx, db)
	assertCurrentPortfolioObjects(t, ctx, db)
	assertSessionTargetFactModeConstraints(t, ctx, db)
	assertPortfolioBaselineLedger(t, ctx, db)

	applyPortfolioBaselines(t, ctx, db)
	assertCurrentPortfolioObjects(t, ctx, db)
	assertPortfolioBaselineLedger(t, ctx, db)
}

func newPortfolioBaselineDatabase(t *testing.T) *sql.DB {
	t.Helper()
	adminDSN := strings.TrimSpace(os.Getenv("HUSHINE_TEST_PG_ADMIN_DSN"))
	if adminDSN == "" {
		t.Skip("HUSHINE_TEST_PG_ADMIN_DSN is required for fresh portfolio bootstrap")
	}
	admin, err := sql.Open("postgres", adminDSN)
	if err != nil {
		t.Fatalf("open portfolio baseline admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := admin.PingContext(ctx); err != nil {
		t.Fatalf("HUSHINE_TEST_PG_ADMIN_DSN is set but unavailable: %v", err)
	}

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("generate portfolio baseline database suffix: %v", err)
	}
	database := fmt.Sprintf(
		"hushine_portfolio_baseline_%d_%s",
		os.Getpid(),
		hex.EncodeToString(suffix[:]),
	)
	if !portfolioBaselineDatabasePattern.MatchString(database) {
		t.Fatalf("unsafe portfolio baseline database name %q", database)
	}
	if _, err := admin.ExecContext(
		ctx,
		"CREATE DATABASE "+pq.QuoteIdentifier(database),
	); err != nil {
		t.Fatalf("create portfolio baseline database %s: %v", database, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = admin.ExecContext(
			cleanupCtx,
			`SELECT pg_terminate_backend(pid)
			 FROM pg_stat_activity
			 WHERE datname=$1 AND pid <> pg_backend_pid()`,
			database,
		)
		if _, err := admin.ExecContext(
			cleanupCtx,
			"DROP DATABASE "+pq.QuoteIdentifier(database),
		); err != nil {
			t.Errorf("drop portfolio baseline database %s: %v", database, err)
		}
	})

	targetDSN, err := portfolioBaselineDSN(adminDSN, database)
	if err != nil {
		t.Fatalf("build portfolio baseline DSN: %v", err)
	}
	db, err := sql.Open("postgres", targetDSN)
	if err != nil {
		t.Fatalf("open portfolio baseline database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect portfolio baseline database: %v", err)
	}
	return db
}

func portfolioBaselineDSN(adminDSN, database string) (string, error) {
	if !strings.Contains(adminDSN, "://") {
		return strings.TrimSpace(adminDSN) + " dbname=" + database, nil
	}
	parsed, err := url.Parse(adminDSN)
	if err != nil {
		return "", err
	}
	if parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
		return "", fmt.Errorf("HUSHINE_TEST_PG_ADMIN_DSN must use postgres, got %q", parsed.Scheme)
	}
	parsed.Path = "/" + database
	return parsed.String(), nil
}

func applyPortfolioBaselines(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	for _, filename := range []string{
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
	} {
		var ledgerExists bool
		if err := db.QueryRowContext(
			ctx,
			`SELECT to_regclass('public.schema_migrations') IS NOT NULL`,
		).Scan(&ledgerExists); err != nil {
			t.Fatalf("inspect portfolio migration ledger: %v", err)
		}
		if ledgerExists {
			var applied bool
			if err := db.QueryRowContext(
				ctx,
				`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE filename=$1)`,
				filename,
			).Scan(&applied); err != nil {
				t.Fatalf("query portfolio migration %s: %v", filename, err)
			}
			if applied {
				continue
			}
		}

		raw, err := os.ReadFile(filepath.Clean(filename))
		if err != nil {
			t.Fatalf("read portfolio baseline %s: %v", filename, err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin portfolio baseline %s: %v", filename, err)
		}
		if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("apply portfolio baseline %s: %v", filename, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO schema_migrations(filename) VALUES($1) ON CONFLICT DO NOTHING`,
			filename,
		); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record portfolio baseline %s: %v", filename, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit portfolio baseline %s: %v", filename, err)
		}
	}
}

func assertCurrentPortfolioObjects(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	for _, table := range []string{
		"spot_session_risk_facts",
		"strategy_indicator_definitions",
		"strategy_indicator_chunks",
		"strategy_launch_operations",
		"strategy_leverage_apply_attempts",
		"strategy_target_admissions",
		"strategy_session_target_facts",
		"strategy_leverage_notification_outbox",
	} {
		var exists bool
		if err := db.QueryRowContext(
			ctx,
			`SELECT to_regclass('public.' || $1) IS NOT NULL`,
			table,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("portfolio baseline table %s exists=%t err=%v", table, exists, err)
		}
	}

	for _, column := range []struct{ table, name string }{
		{"strategy_sessions", "indicator_finalization_pending"},
		{"reconciliation_runs", "repair_source"},
		{"reconciliation_runs", "repair_status"},
		{"reconciliation_runs", "repaired_identities_json"},
		{"strategy_target_admissions", "lease_expires_at"},
		{"strategy_session_target_facts", "required_margin_mode"},
		{"strategy_session_target_facts", "confirmed_margin_mode"},
		{"strategy_session_target_facts", "required_position_mode"},
		{"strategy_session_target_facts", "confirmed_position_mode"},
	} {
		var exists bool
		if err := db.QueryRowContext(
			ctx,
			`SELECT EXISTS(
			   SELECT 1 FROM information_schema.columns
			   WHERE table_schema='public' AND table_name=$1 AND column_name=$2
			 )`,
			column.table,
			column.name,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("portfolio baseline column %s.%s exists=%t err=%v", column.table, column.name, exists, err)
		}
	}

	for _, object := range []string{
		"idx_spot_session_risk_facts_session",
		"idx_reconciliation_runs_run_id",
		"idx_reconciliation_runs_pending_run_id",
		"uidx_strategy_target_admissions_holder",
		"idx_strategy_leverage_notification_outbox_drain",
	} {
		var exists bool
		if err := db.QueryRowContext(
			ctx,
			`SELECT to_regclass('public.' || $1) IS NOT NULL`,
			object,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("portfolio baseline index %s exists=%t err=%v", object, exists, err)
		}
	}

	var triggerExists bool
	if err := db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM pg_trigger
		   WHERE tgrelid='strategy_indicator_chunks'::regclass
		     AND tgname='strategy_indicator_chunks_v2_validate_trigger'
		     AND NOT tgisinternal
		 )`,
	).Scan(&triggerExists); err != nil || !triggerExists {
		t.Fatalf("portfolio Indicator V2 validation trigger exists=%t err=%v", triggerExists, err)
	}
}

func assertSessionTargetFactModeConstraints(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var userID, portfolioID, venueID int64
	if err := db.QueryRowContext(ctx, `
		INSERT INTO users (username, password_hash)
		VALUES ('target-fact-mode-user', 'test-hash')
		RETURNING id`).Scan(&userID); err != nil {
		t.Fatalf("create target-fact mode user: %v", err)
	}
	if err := db.QueryRowContext(ctx, `
		INSERT INTO portfolios (user_id, name, environment)
		VALUES ($1, 'target-fact-mode-portfolio', 1)
		RETURNING portfolio_id`, userID).Scan(&portfolioID); err != nil {
		t.Fatalf("create target-fact mode Portfolio: %v", err)
	}
	if err := db.QueryRowContext(ctx, `
		INSERT INTO venues (
			user_id, portfolio_id, exchange, market, environment, display_name,
			api_key, credential_info, credential_key_version, credential_fingerprint,
			margin_mode, position_mode
		) VALUES ($1, $2, 1, 2, 1, 'target-fact-mode-venue',
		          'target-fact-api-key', 'target-fact-secret', 'test',
		          'target-fact-fingerprint', 1, 1)
		RETURNING venue_id`, userID, portfolioID).Scan(&venueID); err != nil {
		t.Fatalf("create target-fact mode Venue: %v", err)
	}
	const sessionID = "target-fact-mode-session"
	if _, err := db.ExecContext(ctx, `
		INSERT INTO strategy_sessions (
			session_id, portfolio_id, user_id, environment, status, runtime_id
		) VALUES ($1, $2, $3, 1, 1, 'target-fact-runtime')`,
		sessionID, portfolioID, userID); err != nil {
		t.Fatalf("create target-fact mode Session: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO session_venues (
			session_id, venue_id, portfolio_id, user_id, exchange, market,
			environment, display_name, api_key, credential_fingerprint,
			margin_mode, position_mode, venue_status
		) VALUES ($1, $2, $3, $4, 1, 2, 1, 'target-fact-mode-venue',
		          'target-fact-api-key', 'target-fact-fingerprint', 1, 1, 1)`,
		sessionID, venueID, portfolioID, userID); err != nil {
		t.Fatalf("create target-fact mode Session Venue: %v", err)
	}

	for _, test := range []struct {
		name              string
		requiredMargin    string
		confirmedMargin   string
		requiredPosition  string
		confirmedPosition string
		constraint        string
	}{
		{name: "required margin", requiredMargin: "portfolio", confirmedMargin: "cross", requiredPosition: "one_way", confirmedPosition: "one_way", constraint: "chk_strategy_session_target_facts_required_margin_mode"},
		{name: "confirmed margin", requiredMargin: "cross", confirmedMargin: "portfolio", requiredPosition: "one_way", confirmedPosition: "one_way", constraint: "chk_strategy_session_target_facts_confirmed_margin_mode"},
		{name: "required position", requiredMargin: "cross", confirmedMargin: "cross", requiredPosition: "dual", confirmedPosition: "one_way", constraint: "chk_strategy_session_target_facts_required_position_mode"},
		{name: "confirmed position", requiredMargin: "cross", confirmedMargin: "cross", requiredPosition: "one_way", confirmedPosition: "dual", constraint: "chk_strategy_session_target_facts_confirmed_position_mode"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := db.ExecContext(ctx, `
				INSERT INTO strategy_session_target_facts (
					session_id, venue_id, exchange, environment, market, symbol,
					effective_leverage, leverage_source, confirmed_leverage,
					required_margin_mode, confirmed_margin_mode,
					required_position_mode, confirmed_position_mode, confirmed_at
				) VALUES ($1, $2, 1, 1, 2, 'BTCUSDT', 5, 'strategy_default', 5,
				          $3, $4, $5, $6, NOW())`,
				sessionID, venueID, test.requiredMargin, test.confirmedMargin,
				test.requiredPosition, test.confirmedPosition)
			if err == nil {
				t.Fatal("invalid Session target fact mode insert succeeded")
			}
			var pqErr *pq.Error
			if !errors.As(err, &pqErr) || pqErr.Code != "23514" || pqErr.Constraint != test.constraint {
				t.Fatalf("invalid Session target fact mode error = %v, want check constraint %q", err, test.constraint)
			}
		})
	}
}

func assertPortfolioBaselineLedger(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	rows, err := db.QueryContext(
		ctx,
		`SELECT filename FROM schema_migrations ORDER BY filename`,
	)
	if err != nil {
		t.Fatalf("query portfolio baseline ledger: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var filename string
		if err := rows.Scan(&filename); err != nil {
			t.Fatalf("scan portfolio baseline ledger: %v", err)
		}
		got = append(got, filename)
	}
	want := []string{
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("portfolio baseline ledger = %v, want %v", got, want)
	}
}
