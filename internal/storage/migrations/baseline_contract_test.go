package migrations_test

import (
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestCurrentPortfolioMigrationSet(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".sql") {
			got = append(got, entry.Name())
		}
	}
	sort.Strings(got)
	want := []string{
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
		"0002_spot_risk_facts.sql",
		"0003_spot_reconciliation_repair.sql",
		"0004_spot_close_reconciliation_pending.sql",
		"0005_runtime_indicator_v2.sql",
		"0006_strategy_owned_futures_leverage.sql",
		"0007_strategy_leverage_notification_outbox.sql",
		"0008_strategy_session_deprecated_leverage_zero.sql",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("portfolio migration set = %v, want %v", got, want)
	}
}
