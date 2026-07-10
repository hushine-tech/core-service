package migrations_test

import (
	"regexp"
	"testing"
)

func TestCurrentPortfolioBaselineUsesEnvironmentAndStopFailedStatus(t *testing.T) {
	sql := readCurrentBaseline(t)
	legacyPortfolioRoutingColumn := regexp.MustCompile(`(?i)\bmode\b`)
	if legacyPortfolioRoutingColumn.MatchString(sql) {
		t.Fatal("current baseline must use environment, not the legacy portfolio-routing column")
	}
	stopFailedStatus := regexp.MustCompile(`(?is)chk_strategy_sessions_status\s+check\s*\(.*?\b10\b`)
	if !stopFailedStatus.MatchString(sql) {
		t.Fatal("strategy_sessions status constraint must allow 10 (stop_failed)")
	}
}
