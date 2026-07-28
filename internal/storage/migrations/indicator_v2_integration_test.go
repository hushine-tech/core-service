//go:build integration

package migrations_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	_ "github.com/lib/pq"
)

const indicatorV2Migration = "0005_runtime_indicator_v2.sql"

var indicatorAcceptanceDatabasePattern = regexp.MustCompile(
	`^hushine_indicator_acceptance_[a-z0-9_]+$`,
)

func TestIndicatorV2FreshBootstrapIsCompleteAndIdempotent(t *testing.T) {
	db := newIndicatorMigrationDatabase(t, "fresh")
	ctx := context.Background()

	applyAllIndicatorMigrations(t, ctx, db)
	before := retainedTableFingerprints(t, ctx, db)
	applyAllIndicatorMigrations(t, ctx, db)
	after := retainedTableFingerprints(t, ctx, db)

	assertFingerprintsEqual(t, before, after)
	assertIndicatorV2Schema(t, ctx, db)
	assertMigrationLedgerCount(t, ctx, db, indicatorV2Migration, 1)
}

func TestIndicatorV1PopulatedUpgradePreservesEveryRetainedTable(t *testing.T) {
	db := newIndicatorMigrationDatabase(t, "upgrade")
	ctx := context.Background()
	applyAllIndicatorMigrations(t, ctx, db)
	seedIndicatorUpgradeRetainedRows(t, ctx, db)
	applySQLFile(t, ctx, db, filepath.Join("testdata", "indicator_v1_fixture.sql"))

	before := retainedTableFingerprints(t, ctx, db)
	assertEveryRetainedTableNonEmpty(t, before)
	if got := countRows(t, ctx, db, "strategy_indicator_definitions"); got != 2 {
		t.Fatalf("legacy definitions = %d, want 2", got)
	}
	if got := countRows(t, ctx, db, "strategy_indicator_chunks"); got != 2 {
		t.Fatalf("legacy chunks = %d, want 2", got)
	}

	assertIndicatorMigrationRollback(t, ctx, db)
	applyIndicatorMigration(t, ctx, db, indicatorV2Migration, true)

	after := retainedTableFingerprints(t, ctx, db)
	assertFingerprintsEqual(t, before, after)
	if got := countRows(t, ctx, db, "strategy_indicator_definitions"); got != 0 {
		t.Fatalf("V2 definitions after destructive indicator cutover = %d, want 0", got)
	}
	if got := countRows(t, ctx, db, "strategy_indicator_chunks"); got != 0 {
		t.Fatalf("V2 chunks after destructive indicator cutover = %d, want 0", got)
	}
	var pendingRows int
	if err := db.QueryRowContext(
		ctx,
		`SELECT count(*)
		 FROM strategy_sessions
		 WHERE indicator_finalization_pending`,
	).Scan(&pendingRows); err != nil {
		t.Fatalf("query upgraded finalization pending rows: %v", err)
	}
	if pendingRows != 0 {
		t.Fatalf("upgraded pending session rows = %d, want 0", pendingRows)
	}
	assertIndicatorV2Schema(t, ctx, db)
	assertMigrationLedgerCount(t, ctx, db, indicatorV2Migration, 1)

	applyAllIndicatorMigrations(t, ctx, db)
	assertFingerprintsEqual(t, after, retainedTableFingerprints(t, ctx, db))
	assertMigrationLedgerCount(t, ctx, db, indicatorV2Migration, 1)
}

func newIndicatorMigrationDatabase(t *testing.T, purpose string) *sql.DB {
	t.Helper()
	adminDSN := strings.TrimSpace(os.Getenv("HUSHINE_TEST_PG_ADMIN_DSN"))
	if adminDSN == "" {
		t.Skip("HUSHINE_TEST_PG_ADMIN_DSN is required for integration tests")
	}
	admin, err := sql.Open("postgres", adminDSN)
	if err != nil {
		t.Fatalf("open admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx := context.Background()
	if err := admin.PingContext(ctx); err != nil {
		t.Fatalf("ping admin database: %v", err)
	}

	database := strings.TrimSpace(os.Getenv("HUSHINE_TEST_DATABASE_NAME"))
	if database == "" {
		var suffix [8]byte
		if _, err := rand.Read(suffix[:]); err != nil {
			t.Fatalf("generate database suffix: %v", err)
		}
		database = fmt.Sprintf(
			"hushine_indicator_acceptance_%s_%d_%s",
			purpose,
			os.Getpid(),
			hex.EncodeToString(suffix[:]),
		)
	}
	if !indicatorAcceptanceDatabasePattern.MatchString(database) {
		t.Fatalf("unsafe HUSHINE_TEST_DATABASE_NAME %q", database)
	}
	var exists bool
	if err := admin.QueryRowContext(
		ctx,
		`SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname=$1)`,
		database,
	).Scan(&exists); err != nil {
		t.Fatalf("check acceptance database: %v", err)
	}
	if exists {
		t.Fatalf("refusing pre-existing acceptance database %q", database)
	}
	if _, err := admin.ExecContext(
		ctx,
		"CREATE DATABASE "+pq.QuoteIdentifier(database),
	); err != nil {
		t.Fatalf("create acceptance database %s: %v", database, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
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
			t.Errorf("drop acceptance database %s: %v", database, err)
		}
	})

	targetDSN := indicatorMigrationDatabaseDSN(t, adminDSN, database)
	db, err := sql.Open("postgres", targetDSN)
	if err != nil {
		t.Fatalf("open acceptance database: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("ping acceptance database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func indicatorMigrationDatabaseDSN(t *testing.T, adminDSN, database string) string {
	t.Helper()
	parsed, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse HUSHINE_TEST_PG_ADMIN_DSN: %v", err)
	}
	if parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
		t.Fatalf(
			"HUSHINE_TEST_PG_ADMIN_DSN must be a postgres URL, got %q",
			parsed.Scheme,
		)
	}
	parsed.Path = "/" + database
	return parsed.String()
}

func applyAllIndicatorMigrations(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read migrations: %v", err)
	}
	var filenames []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			filenames = append(filenames, entry.Name())
		}
	}
	sort.Strings(filenames)
	for _, filename := range filenames {
		applyIndicatorMigration(t, ctx, db, filename, false)
	}
}

func applyIndicatorMigration(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	filename string,
	authorizeLegacy bool,
) {
	t.Helper()
	var applied bool
	var ledgerExists bool
	if err := db.QueryRowContext(
		ctx,
		`SELECT to_regclass('public.schema_migrations') IS NOT NULL`,
	).Scan(&ledgerExists); err != nil {
		t.Fatalf("inspect migration ledger for %s: %v", filename, err)
	}
	if ledgerExists {
		if err := db.QueryRowContext(
			ctx,
			`SELECT EXISTS(
			   SELECT 1 FROM schema_migrations WHERE filename=$1
			 )`,
			filename,
		).Scan(&applied); err != nil {
			t.Fatalf("query migration ledger for %s: %v", filename, err)
		}
	}
	if applied {
		return
	}
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatalf("read migration %s: %v", filename, err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin migration %s: %v", filename, err)
	}
	if authorizeLegacy {
		if _, err := tx.ExecContext(
			ctx,
			`SET LOCAL hushine.indicator_v2_cutover='approved'`,
		); err != nil {
			_ = tx.Rollback()
			t.Fatalf("authorize migration %s: %v", filename, err)
		}
	}
	if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("apply migration %s: %v", filename, err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO schema_migrations(filename)
		 VALUES($1)
		 ON CONFLICT(filename) DO NOTHING`,
		filename,
	); err != nil {
		_ = tx.Rollback()
		t.Fatalf("record migration %s: %v", filename, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit migration %s: %v", filename, err)
	}
}

func applySQLFile(t *testing.T, ctx context.Context, db *sql.DB, filename string) {
	t.Helper()
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatalf("read SQL fixture %s: %v", filename, err)
	}
	if _, err := db.ExecContext(ctx, string(raw)); err != nil {
		t.Fatalf("apply SQL fixture %s: %v", filename, err)
	}
}

type tableFingerprint struct {
	Count int64
	Hash  string
}

var indicatorRetainedTables = []string{
	"users",
	"portfolios",
	"venues",
	"venue_wallet_states",
	"venue_events",
	"strategies",
	"portfolio_strategies",
	"strategy_sessions",
	"session_venues",
	"portfolio_snapshots",
	"notification_settings",
	"notification_channels",
	"notification_plans",
	"reconciliation_runs",
}

func retainedTableFingerprints(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
) map[string]tableFingerprint {
	t.Helper()
	out := make(map[string]tableFingerprint, len(indicatorRetainedTables))
	for _, table := range indicatorRetainedTables {
		rowJSON := "to_jsonb(row_value)"
		if table == "strategy_sessions" {
			rowJSON = "(to_jsonb(row_value) - 'indicator_finalization_pending')"
		}
		query := fmt.Sprintf(
			`SELECT count(*),
			        md5(COALESCE(
			          string_agg(%s::text, '' ORDER BY %s::text),
			          ''
			        ))
			 FROM %s AS row_value`,
			rowJSON,
			rowJSON,
			pq.QuoteIdentifier(table),
		)
		var fingerprint tableFingerprint
		if err := db.QueryRowContext(ctx, query).Scan(
			&fingerprint.Count,
			&fingerprint.Hash,
		); err != nil {
			t.Fatalf("fingerprint retained table %s: %v", table, err)
		}
		out[table] = fingerprint
	}
	return out
}

func assertFingerprintsEqual(
	t *testing.T,
	before map[string]tableFingerprint,
	after map[string]tableFingerprint,
) {
	t.Helper()
	for _, table := range indicatorRetainedTables {
		if before[table] != after[table] {
			t.Fatalf(
				"retained table %s changed: before=%+v after=%+v",
				table,
				before[table],
				after[table],
			)
		}
	}
}

func assertEveryRetainedTableNonEmpty(
	t *testing.T,
	fingerprints map[string]tableFingerprint,
) {
	t.Helper()
	for _, table := range indicatorRetainedTables {
		if fingerprints[table].Count == 0 {
			t.Fatalf("retained table %s must be non-empty before cutover", table)
		}
	}
}

func seedIndicatorUpgradeRetainedRows(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
) {
	t.Helper()
	const seed = `
INSERT INTO notification_plans (
  plan_code, notification_enabled, allow_system, allow_strategy, allow_custom,
  custom_rate_limit_per_minute, custom_rate_limit_burst, updated_at
) VALUES ('acceptance', TRUE, TRUE, TRUE, TRUE, 60, 10, '2026-01-01T00:00:00Z');

INSERT INTO users (id, username, password_hash, created_at, plan_code)
VALUES (100, 'indicator-upgrade-user', 'hash', '2026-01-01T00:00:00Z', 'acceptance');

INSERT INTO portfolios (
  portfolio_id, user_id, name, description, environment, status,
  total_value, wallet_balance, available_balance, snapshot_json,
  state_updated_at, created_at, updated_at
) VALUES (
  200, 100, 'indicator-upgrade-portfolio', 'retained', 0, 1,
  1000, 900, 800, '{"retained":true}', '2026-01-01T00:00:00Z',
  '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
);

INSERT INTO strategies (
  strategy_id, name, version, description, code, archived, created_at,
  user_id, runtime_version, runtime_profile
) VALUES (
  300, 'Indicator Upgrade', '1.0.0', 'retained', 'def on_bar(ctx): pass',
  FALSE, '2026-01-01T00:00:00Z', 100, '1.0.0', 'platform-python-3.13'
);

INSERT INTO portfolio_strategies (
  portfolio_id, strategy_id, active, mounted_at
) VALUES (200, 300, TRUE, '2026-01-01T00:00:00Z');

INSERT INTO venues (
  venue_id, user_id, portfolio_id, exchange, market, environment, status,
  display_name, description, api_key, credential_info,
  credential_key_version, credential_fingerprint, margin_mode, position_mode,
  created_at, updated_at
) VALUES (
  400, 100, 200, 1, 1, 0, 1, 'Retained Spot', 'retained',
  'sim_btv_0123456789abcdef0123456789abcdef', '', 'synthetic', '', 0, 0,
  '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
);

INSERT INTO venue_wallet_states (
  venue_id, portfolio_id, user_id, exchange, environment, market,
  total_value, wallet_balance, available_balance, snapshot_json, updated_at
) VALUES (
  400, 200, 100, 1, 0, 1, 1000, 900, 800, '{"BTC":"1"}',
  '2026-01-01T00:00:00Z'
);

INSERT INTO venue_events (
  event_id, venue_id, portfolio_id, user_id, event_type, reason,
  detail_json, created_at
) VALUES (
  500, 400, 200, 100, 1, 'retained', '{"retained":true}',
  '2026-01-01T00:00:00Z'
);

INSERT INTO strategy_sessions (
  session_id, portfolio_id, user_id, strategy_id, environment, status,
  "interval", start_time_ms, end_time_ms, bars_processed, error, error_code,
  error_message, error_detail_json, runtime_id, runtime_source, runtime_name,
  session_type, runtime_version, session_name, leverage,
  indicator_finalization_pending, started_at, completed_at, created_at
) VALUES (
  'session-indicator-v1-upgrade', 200, 100, 300, 0, 2, '1m', 1000, 2000,
  2, '', '', '', '{}', 'runtime-upgrade', 'hosted', 'Retained Runtime',
  'backtest', '1.0.0', 'Retained Session', 1, FALSE,
  '2026-01-01T00:00:00Z', NULL, '2026-01-01T00:00:00Z'
);

INSERT INTO session_venues (
  session_id, venue_id, portfolio_id, user_id, exchange, market, environment,
  display_name, api_key, credential_fingerprint, margin_mode, position_mode,
  venue_status, captured_at
) VALUES (
  'session-indicator-v1-upgrade', 400, 200, 100, 1, 1, 0, 'Retained Spot',
  'sim_btv_0123456789abcdef0123456789abcdef', '', 0, 0, 1,
  '2026-01-01T00:00:00Z'
);

INSERT INTO portfolio_snapshots (
  "time", portfolio_id, user_id, environment, total_value, wallet_balance,
  available_balance, snapshot_reason, strategy_id, session_id, snapshot_json
) VALUES (
  '2026-01-01T00:00:00Z', 200, 100, 0, 1000, 900, 800, 1, 300,
  'session-indicator-v1-upgrade', '{"retained":true}'
);

INSERT INTO notification_settings (
  user_id, enabled, system_enabled, strategy_enabled, custom_enabled,
  last_delivery_status, created_at, updated_at
) VALUES (
  100, TRUE, TRUE, TRUE, TRUE, 'success',
  '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
);

INSERT INTO notification_channels (
  id, user_id, channel, status, target_id, target_type, target_label,
  bound_at, last_delivery_status, created_at, updated_at
) VALUES (
  600, 100, 'telegram', 'bound', '12345', 'private', '@retained',
  '2026-01-01T00:00:00Z', 'success',
  '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
);

INSERT INTO reconciliation_runs (
  "time", run_id, portfolio_id, user_id, session_id, strategy_id, environment,
  snapshot_reason, run_type, hard_pass, soft_pass, portfolio_diff_json,
  venue_diffs_json
) VALUES (
  '2026-01-01T00:00:00Z', 'retained-run', 200, 100,
  'session-indicator-v1-upgrade', 300, 0, 1, 'terminal', TRUE, TRUE,
  '{"retained":true}', '[]'
);`
	if _, err := db.ExecContext(ctx, seed); err != nil {
		t.Fatalf("seed retained upgrade rows: %v", err)
	}
}

func assertIndicatorMigrationRollback(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
) {
	t.Helper()
	raw, err := os.ReadFile(indicatorV2Migration)
	if err != nil {
		t.Fatalf("read V2 migration: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin forced rollback migration: %v", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`SET LOCAL hushine.indicator_v2_cutover='approved'`,
	); err != nil {
		_ = tx.Rollback()
		t.Fatalf("authorize forced rollback migration: %v", err)
	}
	if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("execute forced rollback migration: %v", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO schema_migrations(filename) VALUES(NULL)`,
	); err == nil {
		_ = tx.Rollback()
		t.Fatal("forced migration ledger error unexpectedly succeeded")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback forced migration error: %v", err)
	}

	var legacyValuesJSON bool
	if err := db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM information_schema.columns
		   WHERE table_schema='public'
		     AND table_name='strategy_indicator_chunks'
		     AND column_name='values_json'
		 )`,
	).Scan(&legacyValuesJSON); err != nil {
		t.Fatalf("inspect rolled-back legacy schema: %v", err)
	}
	if !legacyValuesJSON {
		t.Fatal("failed migration did not restore legacy values_json schema")
	}
	if got := countRows(t, ctx, db, "strategy_indicator_chunks"); got != 2 {
		t.Fatalf("legacy chunks after rollback = %d, want 2", got)
	}
	assertMigrationLedgerCount(t, ctx, db, indicatorV2Migration, 0)
}

func assertIndicatorV2Schema(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var shapeColumns int
	if err := db.QueryRowContext(
		ctx,
		`SELECT count(*)
		 FROM information_schema.columns
		 WHERE table_schema='public'
		   AND (
		     (table_name='strategy_indicator_chunks' AND column_name IN (
		       'start_sequence','end_sequence','times_ms','scalar_values',
		       'markers_json','revision','finalized','protocol_version'
		     ))
		     OR (table_name='strategy_indicator_definitions'
		         AND column_name='protocol_version')
		     OR (table_name='strategy_sessions'
		         AND column_name='indicator_finalization_pending')
		   )`,
	).Scan(&shapeColumns); err != nil {
		t.Fatalf("inspect V2 schema columns: %v", err)
	}
	if shapeColumns != 10 {
		t.Fatalf("V2 schema columns = %d, want 10", shapeColumns)
	}
	var legacyValuesJSON bool
	if err := db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM information_schema.columns
		   WHERE table_schema='public'
		     AND table_name='strategy_indicator_chunks'
		     AND column_name='values_json'
		 )`,
	).Scan(&legacyValuesJSON); err != nil {
		t.Fatalf("inspect legacy values_json: %v", err)
	}
	if legacyValuesJSON {
		t.Fatal("legacy values_json remains after V2 migration")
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
	).Scan(&triggerExists); err != nil {
		t.Fatalf("inspect V2 validation trigger: %v", err)
	}
	if !triggerExists {
		t.Fatal("V2 validation trigger is missing")
	}
	var cascadeForeignKeys int
	if err := db.QueryRowContext(
		ctx,
		`SELECT count(*)
		 FROM pg_constraint
		 WHERE conname IN (
		   'strategy_indicator_definitions_session_id_fkey',
		   'strategy_indicator_chunks_definition_fkey'
		 )
		   AND confdeltype='c'`,
	).Scan(&cascadeForeignKeys); err != nil {
		t.Fatalf("inspect V2 cascade foreign keys: %v", err)
	}
	if cascadeForeignKeys != 2 {
		t.Fatalf("V2 cascade foreign keys = %d, want 2", cascadeForeignKeys)
	}
}

func assertMigrationLedgerCount(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	filename string,
	want int,
) {
	t.Helper()
	var got int
	if err := db.QueryRowContext(
		ctx,
		`SELECT count(*) FROM schema_migrations WHERE filename=$1`,
		filename,
	).Scan(&got); err != nil {
		t.Fatalf("query migration ledger %s: %v", filename, err)
	}
	if got != want {
		t.Fatalf("migration ledger %s count = %d, want %d", filename, got, want)
	}
}

func countRows(t *testing.T, ctx context.Context, db *sql.DB, table string) int64 {
	t.Helper()
	var count int64
	if err := db.QueryRowContext(
		ctx,
		"SELECT count(*) FROM "+pq.QuoteIdentifier(table),
	).Scan(&count); err != nil {
		t.Fatalf("count rows in %s: %v", table, err)
	}
	return count
}
