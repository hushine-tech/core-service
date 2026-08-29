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

func currentBaselineTable(t *testing.T, table string) string {
	t.Helper()
	sql := readCurrentBaseline(t)
	startMarker := "create table if not exists " + table
	start := strings.Index(sql, startMarker)
	if start < 0 {
		t.Fatalf("current baseline is missing %s", table)
	}
	tableSQL := sql[start:]
	end := strings.Index(tableSQL, "\n);\n")
	if end < 0 {
		t.Fatalf("current baseline table %s has no terminator", table)
	}
	return tableSQL[:end]
}

func TestCurrentPortfolioBaselineContainsFinalContracts(t *testing.T) {
	sql := readCurrentBaseline(t)
	for _, forbidden := range []string{
		"rename column",
		"drop table",
		"drop column",
		"add column if not exists",
		"hushine.indicator_v2_cutover",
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
		"create table if not exists spot_session_risk_facts",
		"uq_spot_session_risk_facts_route",
		"idx_spot_session_risk_facts_session",
		"repair_source text default ''::text not null",
		"repair_status text default 'compare_only'::text not null",
		"repaired_identities_json jsonb default '[]'::jsonb not null",
		"chk_reconciliation_runs_repair_source",
		"repair_status in ('compare_only', 'pending', 'succeeded', 'failed')",
		"idx_reconciliation_runs_run_id",
		"idx_reconciliation_runs_pending_run_id",
		"create table if not exists strategy_launch_operations",
		"create table if not exists strategy_leverage_apply_attempts",
		"create table if not exists strategy_target_admissions",
		"create table if not exists strategy_session_target_facts",
		"uidx_strategy_target_admissions_holder",
		"create table if not exists strategy_leverage_notification_outbox",
		"idx_strategy_leverage_notification_outbox_drain",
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

func TestCurrentPortfolioBaselineDefinesStrategyOwnedFuturesLeverageLifecycle(t *testing.T) {
	sql := readCurrentBaseline(t)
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
			t.Fatalf("current baseline missing strategy leverage lifecycle contract %q", required)
		}
	}

	launchTableSQL := currentBaselineTable(t, "strategy_launch_operations")
	if strings.Contains(launchTableSQL, "foreign key (session_id)") {
		t.Fatal("failed launch operations must not require a Session foreign key")
	}
}

func TestCurrentPortfolioBaselineDefinesFinalSessionTargetFactsForFreshDeployment(t *testing.T) {
	targetFactsSQL := currentBaselineTable(t, "strategy_session_target_facts")
	for _, required := range []string{
		"effective_leverage integer not null",
		"leverage_source text not null",
		"confirmed_leverage integer not null",
		"required_margin_mode text not null",
		"confirmed_margin_mode text not null",
		"required_position_mode text not null",
		"confirmed_position_mode text not null",
		"confirmed_at timestamp with time zone not null",
		"check (required_margin_mode in ('cross', 'isolated'))",
		"check (confirmed_margin_mode in ('cross', 'isolated'))",
		"check (required_position_mode in ('one_way', 'hedge'))",
		"check (confirmed_position_mode in ('one_way', 'hedge'))",
	} {
		if !strings.Contains(targetFactsSQL, required) {
			t.Fatalf("current baseline Session target facts missing %q", required)
		}
	}
}

func TestCurrentPortfolioBaselineDefinesDeduplicatedLeverageNotificationLifecycle(t *testing.T) {
	outboxSQL := currentBaselineTable(t, "strategy_leverage_notification_outbox")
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
		if !strings.Contains(outboxSQL, required) {
			t.Fatalf("current baseline strategy leverage notification outbox missing %q", required)
		}
	}
	for _, forbidden := range []string{
		"session_id", "strategy_id", "credential", "api_key", "ciphertext",
		"fingerprint", "access_token", "bot_token", "runtime_id", "endpoint",
	} {
		if strings.Contains(outboxSQL, forbidden) {
			t.Fatalf("current baseline strategy leverage notification outbox contains forbidden payload field %q", forbidden)
		}
	}
}

func TestCurrentPortfolioBaselineDefinesCanonicalVenueIncomeStorage(t *testing.T) {
	sql := readCurrentBaseline(t)
	incomeTableSQL := currentBaselineTable(t, "venue_income_entries")

	for _, required := range []string{
		"income_entry_id bigint generated always as identity primary key",
		"session_id text not null",
		"venue_id bigint not null",
		"income_type text not null",
		"source text not null",
		"external_transaction_id text",
		"settlement_key text not null",
		"symbol text not null",
		"asset text not null",
		"occurred_at timestamptz not null",
		"calculated_amount numeric(38,18) not null",
		"exchange_amount numeric(38,18)",
		"applied_amount numeric(38,18) not null",
		"reconciliation_delta numeric(38,18) not null",
		"calculation_details jsonb not null default '[]'::jsonb",
		"raw_payload jsonb not null default '{}'::jsonb",
		"status text not null",
		"constraint venue_income_entries_session_venue_fkey",
		"foreign key (session_id, venue_id)",
		"references session_venues(session_id, venue_id) on delete cascade",
		"constraint chk_venue_income_source check (source in ('exchange', 'backtest'))",
		"constraint chk_venue_income_status check (status in ('pending_actual', 'confirmed', 'calculated'))",
		"constraint chk_venue_income_details_array check (jsonb_typeof(calculation_details) = 'array')",
		"constraint chk_venue_income_raw_object check (jsonb_typeof(raw_payload) = 'object')",
	} {
		if !strings.Contains(incomeTableSQL, required) {
			t.Fatalf("venue income table missing contract %q", required)
		}
	}

	for _, required := range []string{
		"create unique index if not exists uq_venue_income_external_transaction",
		"on venue_income_entries (venue_id, income_type, external_transaction_id)",
		"where external_transaction_id is not null",
		"create unique index if not exists uq_venue_income_settlement",
		"on venue_income_entries (session_id, venue_id, income_type, settlement_key)",
		"create index if not exists idx_venue_income_session_delivery",
		"on venue_income_entries (session_id, income_entry_id)",
		"create index if not exists idx_venue_income_route_time",
		"on venue_income_entries (venue_id, income_type, occurred_at)",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("current baseline missing venue income index contract %q", required)
		}
	}

	for _, forbidden := range []string{
		"create table if not exists funding_fee_entries",
		"create table if not exists wallet_ledger",
		"create table if not exists income_entries",
	} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("current baseline must not define a second income or wallet-ledger table %q", forbidden)
		}
	}
}
