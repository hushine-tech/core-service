package migrations_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestFreshOrderMigrationsDoNotCreateLegacyPortfolioEnvironmentColumns(t *testing.T) {
	files := []string{
		"0006_order_venue_hard_cut.sql",
	}
	legacyPortfolioRoutingColumn := regexp.MustCompile(`(?i)\b[m]ode\b`)
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if legacyPortfolioRoutingColumn.Match(raw) {
			t.Fatalf("%s must use environment, not the legacy portfolio-routing column", path)
		}
	}
}

func TestPortfolioHardCutMigrationBackfillsAppliedOrderSchemas(t *testing.T) {
	raw, err := os.ReadFile("0014_rename_account_columns_to_portfolio.sql")
	if err != nil {
		t.Fatalf("read portfolio hard-cut compatibility migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	for _, required := range []string{
		"order_intents",
		"order_lifecycle_events",
		"rename column account_id to portfolio_id",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("compatibility migration must include %q", required)
		}
	}
}
