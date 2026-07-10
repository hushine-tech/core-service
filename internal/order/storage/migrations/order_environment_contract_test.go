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

	for _, forbidden := range []string{"rename column", "drop table", "drop column", "account_id"} {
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
		"uidx_order_lifecycle_event_identity",
		"create_hypertable",
	} {
		if !strings.Contains(sql, required) {
			t.Fatalf("current baseline missing final order contract %q", required)
		}
	}
}
