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
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
)

var orderBaselineDatabasePattern = regexp.MustCompile(
	`^hushine_order_baseline_[a-z0-9_]+$`,
)

func TestOrderBaselineFreshBootstrapIsCompleteAndIdempotent(t *testing.T) {
	db := newOrderBaselineDatabase(t)
	ctx := context.Background()

	applyOrderBaselines(t, ctx, db)
	assertCurrentOrderObjects(t, ctx, db)
	assertOrderBaselineLedger(t, ctx, db)

	applyOrderBaselines(t, ctx, db)
	assertCurrentOrderObjects(t, ctx, db)
	assertOrderBaselineLedger(t, ctx, db)
}

func newOrderBaselineDatabase(t *testing.T) *sql.DB {
	t.Helper()
	adminDSN := strings.TrimSpace(os.Getenv("HUSHINE_TEST_PG_ADMIN_DSN"))
	if adminDSN == "" {
		t.Skip("HUSHINE_TEST_PG_ADMIN_DSN is required for fresh order bootstrap")
	}
	admin, err := sql.Open("postgres", adminDSN)
	if err != nil {
		t.Fatalf("open order baseline admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := admin.PingContext(ctx); err != nil {
		t.Fatalf("HUSHINE_TEST_PG_ADMIN_DSN is set but unavailable: %v", err)
	}

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("generate order baseline database suffix: %v", err)
	}
	database := fmt.Sprintf(
		"hushine_order_baseline_%d_%s",
		os.Getpid(),
		hex.EncodeToString(suffix[:]),
	)
	if !orderBaselineDatabasePattern.MatchString(database) {
		t.Fatalf("unsafe order baseline database name %q", database)
	}
	if _, err := admin.ExecContext(
		ctx,
		"CREATE DATABASE "+pq.QuoteIdentifier(database),
	); err != nil {
		t.Fatalf("create order baseline database %s: %v", database, err)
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
			t.Errorf("drop order baseline database %s: %v", database, err)
		}
	})

	targetDSN, err := orderBaselineDSN(adminDSN, database)
	if err != nil {
		t.Fatalf("build order baseline DSN: %v", err)
	}
	db, err := sql.Open("postgres", targetDSN)
	if err != nil {
		t.Fatalf("open order baseline database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect order baseline database: %v", err)
	}
	return db
}

func orderBaselineDSN(adminDSN, database string) (string, error) {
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

func applyOrderBaselines(t *testing.T, ctx context.Context, db *sql.DB) {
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
			t.Fatalf("inspect order migration ledger: %v", err)
		}
		if ledgerExists {
			var applied bool
			if err := db.QueryRowContext(
				ctx,
				`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE filename=$1)`,
				filename,
			).Scan(&applied); err != nil {
				t.Fatalf("query order migration %s: %v", filename, err)
			}
			if applied {
				continue
			}
		}

		raw, err := os.ReadFile(filepath.Clean(filename))
		if err != nil {
			t.Fatalf("read order baseline %s: %v", filename, err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin order baseline %s: %v", filename, err)
		}
		if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("apply order baseline %s: %v", filename, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO schema_migrations(filename) VALUES($1) ON CONFLICT DO NOTHING`,
			filename,
		); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record order baseline %s: %v", filename, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit order baseline %s: %v", filename, err)
		}
	}
}

func assertCurrentOrderObjects(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	for _, table := range []string{
		"order_fill_identities",
		"spot_close_operations",
		"spot_close_targets",
		"spot_order_admission_leases",
		"order_recovery_signals",
	} {
		var exists bool
		if err := db.QueryRowContext(
			ctx,
			`SELECT to_regclass('public.' || $1) IS NOT NULL`,
			table,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("order baseline table %s exists=%t err=%v", table, exists, err)
		}
	}

	for _, column := range []struct{ table, name string }{
		{"orders", "cumulative_quote_qty"},
		{"order_fills", "quote_qty"},
		{"order_fills", "quote_qty_unresolved"},
		{"order_lifecycle_events", "symbol"},
		{"order_attempts", "recovery_started_at"},
		{"order_attempts", "next_recovery_at"},
		{"order_attempts", "recovery_deadline_at"},
		{"order_attempts", "recovery_attempts"},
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
			t.Fatalf("order baseline column %s.%s exists=%t err=%v", column.table, column.name, exists, err)
		}
	}

	for _, index := range []string{
		"uidx_order_lifecycle_exchange_trade_route",
		"uidx_order_lifecycle_event_identity_route",
		"idx_order_attempts_recovery_due",
		"idx_order_fill_identities_order",
		"idx_spot_close_targets_exchange_order",
	} {
		var exists bool
		if err := db.QueryRowContext(
			ctx,
			`SELECT to_regclass('public.' || $1) IS NOT NULL`,
			index,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("order baseline index %s exists=%t err=%v", index, exists, err)
		}
	}
}

func assertOrderBaselineLedger(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	rows, err := db.QueryContext(
		ctx,
		`SELECT filename FROM schema_migrations ORDER BY filename`,
	)
	if err != nil {
		t.Fatalf("query order baseline ledger: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var filename string
		if err := rows.Scan(&filename); err != nil {
			t.Fatalf("scan order baseline ledger: %v", err)
		}
		got = append(got, filename)
	}
	want := []string{
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("order baseline ledger = %v, want %v", got, want)
	}
}
