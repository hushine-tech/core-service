package migrations_test

import (
	"os"
	"strings"
	"testing"
)

func readCurrentBaseline(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("0001_current_schema_baseline.sql")
	if err != nil {
		t.Fatalf("read current schema baseline: %v", err)
	}
	return strings.ToLower(string(raw))
}

func readMigration(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatalf("read migration %s: %v", name, err)
	}
	return strings.ToLower(string(raw))
}

func TestCurrentPortfolioBaselineContainsFinalContracts(t *testing.T) {
	sql := readCurrentBaseline(t)
	for _, forbidden := range []string{
		"rename column",
		"drop table",
		"drop column",
		"account_id",
		"recovered-user-",
	} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("current baseline contains historical operation/name %q", forbidden)
		}
	}

	for _, required := range []string{
		"create table if not exists users",
		"create table if not exists portfolios",
		"create table if not exists venues",
		"create table if not exists venue_wallet_states",
		"create table if not exists venue_events",
		"create table if not exists strategies",
		"create table if not exists portfolio_strategies",
		"create table if not exists strategy_sessions",
		"create table if not exists session_venues",
		"create table if not exists portfolio_snapshots",
		"create or replace view current_portfolio_snapshots",
		"create table if not exists reconciliation_runs",
		"create table if not exists strategy_indicator_definitions",
		"create table if not exists strategy_indicator_chunks",
		"create table if not exists notification_plans",
		"create table if not exists notification_settings",
		"create table if not exists notification_channels",
		"create_hypertable",
		"'telegram'::text",
		"finalized boolean default false not null",
		"error_code text default ''::text not null",
		"leverage double precision default 1 not null",
		"indicator_finalization_pending boolean default false not null",
		"protocol_version smallint default 2 not null",
		"times_ms bigint[] not null",
		"scalar_values double precision[]",
		"markers_json jsonb",
		"revision bigint not null",
		"start_sequence bigint not null",
		"end_sequence bigint not null",
		"strategy_indicator_chunks_v2_validate",
		"strategy_indicator_chunks_definition_fkey",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("current baseline missing final contract %q", required)
		}
	}
}

func TestCurrentPortfolioBaselinePreservesRoutingAndOwnershipBoundaries(t *testing.T) {
	sql := readCurrentBaseline(t)
	for _, required := range []string{
		"api_key text not null",
		"api_key ~ '^sim_btv_[0-9a-f]{32}$'::text",
		"credential_key_version = 'synthetic'::text",
		"uidx_venues_api_key_scope",
		"portfolio_id bigint,",
		"venue_wallet_states_portfolio_id_fkey",
		"on delete set null",
		"idx_portfolio_snapshots_session_time",
		"chk_strategy_sessions_status",
		"array[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("current baseline missing routing/ownership invariant %q", required)
		}
	}

	for _, forbidden := range []string{
		"notification_settings_user_id_fkey",
		"notification_channels_user_id_fkey",
		"fk_strategies_user_id",
	} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("current baseline must not restore removed local-user FK %q", forbidden)
		}
	}
}

func TestStrategyOwnedFuturesLeverageMigrationDefinesDurableLifecycle(t *testing.T) {
	sql := readMigration(t, "0006_strategy_owned_futures_leverage.sql")
	for _, required := range []string{
		"create table if not exists strategy_launch_operations",
		"operation_id text primary key",
		"session_id text default ''::text not null",
		"primary_error_code text default ''::text not null",
		"primary_error_message text default ''::text not null",
		"primary_error_detail_json jsonb default '{}'::jsonb not null",
		"create table if not exists strategy_leverage_apply_attempts",
		"primary key (operation_id, ordinal)",
		"foreign key (operation_id)",
		"references strategy_launch_operations(operation_id)",
		"previous_leverage integer",
		"target_leverage integer not null",
		"confirmed_leverage integer",
		"rollback_status text default 'not_required'::text not null",
		"create table if not exists strategy_target_admissions",
		"credential_fingerprint text not null",
		"state text default 'active'::text not null",
		"lease_expires_at timestamp with time zone",
		"foreign key (session_id)",
		"references strategy_sessions(session_id)",
		"create unique index if not exists uidx_strategy_target_admissions_holder",
		"(exchange, environment, credential_fingerprint, market, symbol)",
		"where state in ('active', 'recovery_required')",
		"create table if not exists strategy_session_target_facts",
		"effective_leverage integer not null",
		"leverage_source text not null",
		"confirmed_at timestamp with time zone not null",
		"primary key (session_id, venue_id, market, symbol)",
		"foreign key (session_id, venue_id)",
		"references session_venues(session_id, venue_id)",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("strategy leverage migration missing lifecycle contract %q", required)
		}
	}

	launchTableSQL := strings.SplitN(
		sql,
		"create table if not exists strategy_leverage_apply_attempts",
		2,
	)[0]
	if strings.Contains(launchTableSQL, "foreign key (session_id)") {
		t.Fatal("failed launch operations must not require a Session foreign key")
	}
}

func TestDeprecatedSessionLeverageZeroMigrationPreservesLegacyDefault(t *testing.T) {
	baseline := readCurrentBaseline(t)
	for _, required := range []string{
		"leverage double precision default 1 not null",
		"chk_strategy_sessions_leverage check ((leverage >= (0)::double precision))",
	} {
		if !strings.Contains(baseline, required) {
			t.Fatalf("current baseline missing deprecated leverage contract %q", required)
		}
	}

	sql := readMigration(t, "0008_strategy_session_deprecated_leverage_zero.sql")
	for _, required := range []string{
		"drop constraint if exists chk_strategy_sessions_leverage",
		"add constraint chk_strategy_sessions_leverage",
		"check (leverage >= 0)",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("deprecated leverage migration missing %q", required)
		}
	}
	for _, forbidden := range []string{"update strategy_sessions", "default 0"} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("deprecated leverage migration must not contain %q", forbidden)
		}
	}
}

func TestStrategyLeverageNotificationOutboxMigrationDefinesDeduplicatedClaimLifecycle(t *testing.T) {
	sql := readMigration(t, "0007_strategy_leverage_notification_outbox.sql")
	for _, required := range []string{
		"create table if not exists strategy_leverage_notification_outbox",
		"dedupe_key text primary key",
		"operation_id text not null unique",
		"affected_symbols text[] not null",
		"claim_token text default ''::text not null",
		"attempt_count integer default 0 not null",
		"next_attempt_at timestamp with time zone default now() not null",
		"foreign key (operation_id)",
		"references strategy_launch_operations(operation_id)",
		"check (status in ('pending', 'delivering', 'retry', 'delivered'))",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("strategy leverage notification outbox migration missing %q", required)
		}
	}
	for _, forbidden := range []string{
		"session_id", "strategy_id", "credential", "api_key", "ciphertext",
		"fingerprint", "access_token", "bot_token", "runtime_id", "endpoint",
	} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("strategy leverage notification outbox migration contains forbidden payload field %q", forbidden)
		}
	}
}
