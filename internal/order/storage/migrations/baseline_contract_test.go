package migrations_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestCurrentOrderMigrationSetIncludesRecoveryQueue(t *testing.T) {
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
		"0002_spot_order_route_identity.sql",
		"0003_spot_close_operations.sql",
		"0004_attempt_recovery_queue.sql",
		"0005_forced_event_recovery_signals.sql",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("order migration set = %v, want %v", got, want)
	}
}

func TestForcedEventRecoverySignalMigrationIsClassificationOnly(t *testing.T) {
	body, err := os.ReadFile("0005_forced_event_recovery_signals.sql")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ToLower(string(body))
	for _, required := range []string{"create table if not exists order_recovery_signals", "primary key (order_id, exchange_trade_id)", "exchange_event_time"} {
		if !strings.Contains(text, required) {
			t.Fatalf("0005 missing %q", required)
		}
	}
	for _, forbidden := range []string{"qty", "price", "quote", "fee", "commission", "reason"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("0005 contains monetary/reason field %q", forbidden)
		}
	}
	if strings.Contains(text, "consumed_at") {
		t.Fatal("0005 retains consumed signal history instead of deleting classified rows")
	}
}

func TestSpotCloseOperationsMigrationContract(t *testing.T) {
	body, err := os.ReadFile("0003_spot_close_operations.sql")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ToLower(string(body))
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
			t.Fatalf("0003 missing %q", required)
		}
	}
}

func TestCurrentSchemaBaselineRemainsByteIdentical(t *testing.T) {
	body, err := os.ReadFile("0001_current_schema_baseline.sql")
	if err != nil {
		t.Fatal(err)
	}
	got := sha256.Sum256(body)
	if encoded := hex.EncodeToString(got[:]); encoded != "6e2d179b9ecf706de8461ca6443efacfd22cb084ef6b49a0e2c94f2e49881b60" {
		t.Fatalf("0001 sha256 = %s; deployed baseline was modified", encoded)
	}
}

func TestSpotRouteIdentityMigrationContract(t *testing.T) {
	body, err := os.ReadFile("0002_spot_order_route_identity.sql")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ToLower(string(body))
	for _, required := range []string{
		"add column if not exists quote_qty numeric(38,18)",
		"add column if not exists cumulative_quote_qty numeric(38,18)",
		"add column if not exists symbol text",
		"create table if not exists order_fill_identities",
		"venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id",
		"venue_id, exchange, market, symbol, event_identity",
	} {
		if !strings.Contains(text, required) {
			t.Fatalf("0002 missing %q", required)
		}
	}
}
