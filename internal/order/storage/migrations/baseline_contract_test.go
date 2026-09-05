package migrations_test

import (
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestCurrentOrderMigrationSet(t *testing.T) {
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
		"0002_add_order_fill_execution_mark.sql",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("order migration set = %v, want %v", got, want)
	}
}

func readOrderBaseline(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile("0001_current_schema_baseline.sql")
	if err != nil {
		t.Fatalf("read current order baseline: %v", err)
	}
	return strings.ToLower(string(body))
}

func TestCurrentOrderBaselineRecoverySignalIsClassificationOnly(t *testing.T) {
	text := readOrderBaseline(t)
	start := strings.Index(text, "create table if not exists order_recovery_signals")
	if start < 0 {
		t.Fatal("current order baseline is missing order_recovery_signals")
	}
	signalSQL := text[start:]
	if end := strings.Index(signalSQL, "\n);\n"); end >= 0 {
		signalSQL = signalSQL[:end]
	}
	for _, required := range []string{"create table if not exists order_recovery_signals", "primary key (order_id, exchange_trade_id)", "exchange_event_time"} {
		if !strings.Contains(signalSQL, required) {
			t.Fatalf("current order baseline recovery signal missing %q", required)
		}
	}
	for _, forbidden := range []string{"qty", "price", "quote", "fee", "commission", "reason"} {
		if strings.Contains(signalSQL, forbidden) {
			t.Fatalf("current order baseline recovery signal contains monetary/reason field %q", forbidden)
		}
	}
	if strings.Contains(signalSQL, "consumed_at") {
		t.Fatal("current order baseline retains consumed signal history instead of deleting classified rows")
	}
}

func TestCurrentOrderBaselineContainsSpotCloseOperations(t *testing.T) {
	text := readOrderBaseline(t)
	for _, required := range []string{
		"create table if not exists spot_close_operations",
		"primary key (session_id, operation_id)",
		"create table if not exists spot_close_targets",
		"planned_qty numeric(38,18)",
		"create table if not exists spot_order_admission_leases",
		"primary key (venue_id, exchange, market, base_asset)",
		"foreign key (owner_session_id, owner_operation_id)",
	} {
		if !strings.Contains(text, required) {
			t.Fatalf("current order baseline missing %q", required)
		}
	}
}

func TestCurrentOrderBaselineContainsRouteIdentityAndRecoveryQueue(t *testing.T) {
	text := readOrderBaseline(t)
	for _, required := range []string{
		"quote_qty numeric(38,18)",
		"quote_qty_unresolved boolean default false not null",
		"cumulative_quote_qty numeric(38,18)",
		"chk_order_lifecycle_events_new_symbol",
		"create table if not exists order_fill_identities",
		"venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id",
		"venue_id, exchange, market, symbol, event_identity",
		"recovery_started_at timestamp with time zone",
		"next_recovery_at timestamp with time zone",
		"recovery_deadline_at timestamp with time zone",
		"recovery_attempts integer default 0 not null",
		"idx_order_attempts_recovery_due",
	} {
		if !strings.Contains(text, required) {
			t.Fatalf("current order baseline missing %q", required)
		}
	}
}
