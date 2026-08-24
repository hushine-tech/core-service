package migrations_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestCurrentOrderBaselineContainsFinalContracts(t *testing.T) {
	raw, err := os.ReadFile("0001_current_schema_baseline.sql")
	if err != nil {
		t.Fatalf("read current schema baseline: %v", err)
	}
	sql := strings.ToLower(string(raw))

	for _, forbidden := range []string{
		"rename column",
		"drop table",
		"drop column",
		"add column if not exists",
		"account_id",
	} {
		if strings.Contains(sql, forbidden) {
			t.Fatalf("current baseline contains historical operation/name %q", forbidden)
		}
	}
	legacyPortfolioRoutingColumn := regexp.MustCompile(`(?i)\bmode\b`)
	if legacyPortfolioRoutingColumn.MatchString(sql) {
		t.Fatal("current baseline must use environment, not the legacy portfolio-routing column")
	}

	for _, required := range []string{
		"create table if not exists order_intents",
		"create table if not exists order_attempts",
		"create table if not exists orders",
		"create table if not exists order_fills",
		"create table if not exists order_lifecycle_events",
		"portfolio_id bigint not null",
		"venue_id bigint not null",
		"session_id text",
		"post_only boolean default false not null",
		"good_till_date timestamp with time zone",
		"reduce_only boolean default false not null",
		"risk_status text default ''::text not null",
		"risk_reasons_json jsonb default '[]'::jsonb not null",
		"recovery_status text default ''::text not null",
		"event_source text default ''::text not null",
		"event_identity text",
		"chk_order_lifecycle_events_new_symbol",
		"cumulative_quote_qty numeric(38,18)",
		"quote_qty numeric(38,18)",
		"quote_qty_unresolved boolean default false not null",
		"create table if not exists order_fill_identities",
		"uidx_order_lifecycle_event_identity_route",
		"uidx_order_lifecycle_exchange_trade_route",
		"create table if not exists spot_close_operations",
		"create table if not exists spot_close_targets",
		"create table if not exists spot_order_admission_leases",
		"create table if not exists order_recovery_signals",
		"idx_order_attempts_recovery_due",
		"create_hypertable",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("current baseline missing final order contract %q", required)
		}
	}
}
