package migrations_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestFreshAccountMigrationsDoNotCreateLegacyAccountEnvironmentColumns(t *testing.T) {
	files := []string{
		"0001_create_accounts.sql",
		"0002_create_account_snapshots.sql",
		"0004_create_strategy_sessions.sql",
		"0007_create_reconciliation_runs.sql",
		"0017_strategy_runtime_debug_metadata.sql",
	}
	legacyAccountRoutingColumn := regexp.MustCompile(`(?i)\b[m]ode\b`)
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if legacyAccountRoutingColumn.Match(raw) {
			t.Fatalf("%s must use environment, not the legacy account-routing column", path)
		}
	}
}

func TestHardCutStrategySessionsSchemaAllowsStopFailedStatus(t *testing.T) {
	raw, err := os.ReadFile("0019_portfolio_venue_hard_cut.sql")
	if err != nil {
		t.Fatalf("read hard-cut schema: %v", err)
	}
	stopFailedStatus := regexp.MustCompile(`(?is)chk_strategy_sessions_status\s+CHECK\s*\(\s*status\s+IN\s*\([^)]*\b10\b`)
	if !stopFailedStatus.Match(raw) {
		t.Fatal("hard-cut strategy_sessions status constraint must allow 10 (stop_failed)")
	}
}

func TestRuntimeDebugMetadataMigrationBackfillsLegacySessionEnvironment(t *testing.T) {
	raw, err := os.ReadFile("0017_strategy_runtime_debug_metadata.sql")
	if err != nil {
		t.Fatalf("read 0017 migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	if !strings.Contains(sql, "add column if not exists environment") {
		t.Fatal("0017 must backfill strategy_sessions.environment before deriving session_type for old local databases")
	}
}
