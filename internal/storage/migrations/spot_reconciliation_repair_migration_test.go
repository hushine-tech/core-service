package migrations_test

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
)

const portfolioBaselineSHA256 = "5b2bf5a34e9a65e7f2c6fca69a71553dac4c1b00f8b720e5cde3f71eaec5cafe"

func TestSpotReconciliationRepairMigrationContract(t *testing.T) {
	baseline, err := os.ReadFile("0001_current_schema_baseline.sql")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(baseline)); got != portfolioBaselineSHA256 {
		t.Fatalf("0001 SHA-256 = %s, want %s", got, portfolioBaselineSHA256)
	}
	raw, err := os.ReadFile("0003_spot_reconciliation_repair.sql")
	if err != nil {
		t.Fatal(err)
	}
	sqlText := strings.ToLower(string(raw))
	for _, required := range []string{
		"add column if not exists repair_source",
		"add column if not exists repair_status",
		"add column if not exists repaired_identities_json",
		"idx_reconciliation_runs_run_id",
	} {
		if !strings.Contains(sqlText, required) {
			t.Fatalf("0003 missing %q", required)
		}
	}
	for _, forbidden := range []string{"drop table", "drop column", "alter column run_id"} {
		if strings.Contains(sqlText, forbidden) {
			t.Fatalf("0003 contains destructive operation %q", forbidden)
		}
	}
}

func TestSpotClosePendingReconciliationMigrationContract(t *testing.T) {
	raw, err := os.ReadFile("0004_spot_close_reconciliation_pending.sql")
	if err != nil {
		t.Fatal(err)
	}
	sqlText := strings.ToLower(string(raw))
	for _, required := range []string{
		"repair_status in ('compare_only', 'pending', 'succeeded', 'failed')",
		"create index if not exists idx_reconciliation_runs_pending_run_id",
		"on reconciliation_runs (run_id, \"time\" desc)",
		"where repair_status = 'pending'",
	} {
		if !strings.Contains(sqlText, required) {
			t.Fatalf("0004 missing %q", required)
		}
	}
	for _, forbidden := range []string{"drop table", "drop column", "alter column run_id", "create unique index"} {
		if strings.Contains(sqlText, forbidden) {
			t.Fatalf("0004 contains destructive operation %q", forbidden)
		}
	}
}

func TestSpotReconciliationRepairMigrationFreshBootstrap(t *testing.T) {
	db := newMigrationTestDatabase(t)
	applyMigrationFiles(t, db,
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
		"0002_spot_risk_facts.sql",
		"0003_spot_reconciliation_repair.sql",
		"0004_spot_close_reconciliation_pending.sql",
	)
	assertSpotRepairColumns(t, db)
}

func TestSpotReconciliationRepairMigrationPopulatedUpgrade(t *testing.T) {
	db := newMigrationTestDatabase(t)
	applyMigrationFiles(t, db, "0000_create_schema_migrations.sql", "0001_current_schema_baseline.sql", "0002_spot_risk_facts.sql")
	_, err := db.Exec(`INSERT INTO reconciliation_runs (
		time, run_id, portfolio_id, user_id, environment, snapshot_reason, run_type,
		hard_pass, soft_pass, portfolio_diff_json, venue_diffs_json
	) VALUES (NOW(), 'historical-run', 11, 22, 1, 1, 'event', true, true, '{}', '[]')`)
	if err != nil {
		t.Fatalf("seed historical reconciliation run: %v", err)
	}
	applyMigrationFiles(t, db, "0003_spot_reconciliation_repair.sql", "0004_spot_close_reconciliation_pending.sql")
	assertSpotRepairColumns(t, db)
	var source, status, identities string
	if err := db.QueryRow(`SELECT repair_source, repair_status, repaired_identities_json::text FROM reconciliation_runs WHERE run_id='historical-run'`).Scan(&source, &status, &identities); err != nil {
		t.Fatal(err)
	}
	if source != "" || status != "compare_only" || identities != "[]" {
		t.Fatalf("historical defaults source=%q status=%q identities=%q", source, status, identities)
	}
}

func assertSpotRepairColumns(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, column := range []string{"repair_source", "repair_status", "repaired_identities_json"} {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema='public' AND table_name='reconciliation_runs' AND column_name=$1
		)`, column).Scan(&exists); err != nil || !exists {
			t.Fatalf("column %s exists=%t err=%v", column, exists, err)
		}
	}
	var isUnique bool
	if err := db.QueryRow(`SELECT i.indisunique
		FROM pg_index i
		JOIN pg_class c ON c.oid=i.indexrelid
		WHERE c.relname='idx_reconciliation_runs_pending_run_id'`).Scan(&isUnique); err != nil {
		t.Fatalf("pending reconciliation index: %v", err)
	}
	if isUnique {
		t.Fatal("pending reconciliation index cannot be unique without the hypertable time partition")
	}
}
