package migrations_test

import (
	"os"
	"strings"
	"testing"
)

func TestPortfolioVenueHardCutDropsStaleStrategyMounts(t *testing.T) {
	raw, err := os.ReadFile("0019_portfolio_venue_hard_cut.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	if !strings.Contains(sql, "drop table if exists portfolio_strategies") {
		t.Fatal("hard-cut portfolio migration must drop portfolio_strategies so stale mounts cannot attach to recreated portfolio IDs")
	}
	if !strings.Contains(sql, "create table portfolio_strategies") {
		t.Fatal("hard-cut migration must recreate portfolio_strategies after dropping stale mounts")
	}
	if !strings.Contains(sql, "uidx_portfolio_strategies_active") {
		t.Fatal("hard-cut migration must recreate the active-strategy uniqueness guard")
	}
}

func TestVenueSchemaRequiresSyntheticBacktestKeys(t *testing.T) {
	raw, err := os.ReadFile("0019_portfolio_venue_hard_cut.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	for _, forbidden := range []string{
		"api_key text not null default ''",
		"where api_key <> ''",
	} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("venue schema must not contain %q", forbidden)
		}
	}
	for _, required := range []string{
		"api_key text not null",
		"credential_info = ''",
		"credential_key_version = 'synthetic'",
		"credential_fingerprint = ''",
		"api_key ~ '^sim_btv_[0-9a-f]{32}$'",
		"environment in (1, 2)",
		"credential_info <> ''",
		"credential_key_version <> 'synthetic'",
		"create unique index uidx_venues_api_key_scope",
		"on venues(exchange, environment, market, api_key)",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("venue schema missing synthetic-key invariant %q", required)
		}
	}
}

func TestVenueWalletStateSchemaExists(t *testing.T) {
	raw, err := os.ReadFile("0019_portfolio_venue_hard_cut.sql")
	if err != nil {
		t.Fatalf("read 0019 migration: %v", err)
	}
	sql027 := strings.ToLower(string(raw))
	for _, required := range []string{
		"venue_wallet_states",
		"venue_id bigint primary key references venues(venue_id) on delete cascade",
		"portfolio_id bigint references portfolios(portfolio_id) on delete set null",
		"snapshot_json jsonb not null default '{}'::jsonb",
		"idx_venue_wallet_states_portfolio",
	} {
		if !strings.Contains(sql027, required) {
			t.Fatalf("0019 missing venue wallet schema invariant %q", required)
		}
	}
	raw, err = os.ReadFile("0027_allow_unbound_venue_wallet_states.sql")
	if err != nil {
		t.Fatalf("read 0027 migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	for _, required := range []string{
		"alter column portfolio_id drop not null",
		"on delete set null",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("0027 missing unbound venue wallet invariant %q", required)
		}
	}
}

func TestPortfolioSnapshotSessionIndexMigrationBackfillsLegacyColumn(t *testing.T) {
	raw, err := os.ReadFile("0028_portfolio_snapshots_allow_same_market_time.sql")
	if err != nil {
		t.Fatalf("read 0028 migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	addColumn := "add column if not exists session_id"
	createIndex := "create index if not exists idx_portfolio_snapshots_session_time"
	addPos := strings.Index(sql, addColumn)
	indexPos := strings.Index(sql, createIndex)
	if addPos < 0 {
		t.Fatalf("0028 must backfill legacy portfolio_snapshots.session_id before creating the session index")
	}
	if indexPos < 0 {
		t.Fatalf("0028 must create idx_portfolio_snapshots_session_time")
	}
	if addPos > indexPos {
		t.Fatalf("0028 must add session_id before creating idx_portfolio_snapshots_session_time")
	}
}

func TestNotificationTablesDoNotRequireLocalUserRows(t *testing.T) {
	raw, err := os.ReadFile("0034_drop_notification_user_foreign_keys.sql")
	if err != nil {
		t.Fatalf("read 0034 migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	for _, required := range []string{
		"alter table notification_settings",
		"drop constraint if exists notification_settings_user_id_fkey",
		"alter table notification_channels",
		"drop constraint if exists notification_channels_user_id_fkey",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("0034 must decouple notification rows from local users table, missing %q", required)
		}
	}
}

func TestStrategyDefinitionsDoNotRequireLocalUserRows(t *testing.T) {
	raw, err := os.ReadFile("0035_drop_strategy_user_foreign_key.sql")
	if err != nil {
		t.Fatalf("read 0035 migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	for _, required := range []string{
		"alter table strategies",
		"drop constraint if exists fk_strategies_user_id",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("0035 must decouple strategy rows from local users table, missing %q", required)
		}
	}
}

func TestMissingUserRowsAreBackfilledForRuntimePlanLookup(t *testing.T) {
	raw, err := os.ReadFile("0036_backfill_missing_user_rows.sql")
	if err != nil {
		t.Fatalf("read 0036 migration: %v", err)
	}
	sql := strings.ToLower(string(raw))
	for _, required := range []string{
		"insert into users",
		"select distinct user_id from portfolios",
		"select distinct user_id from strategies",
		"select distinct user_id from strategy_sessions",
		"select distinct user_id from notification_settings",
		"select distinct user_id from notification_channels",
		"recovered-user-",
		"on conflict (id) do nothing",
		"pg_get_serial_sequence('users', 'id')",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("0036 must backfill missing local users for plan/profile lookup, missing %q", required)
		}
	}
}
