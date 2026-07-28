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
