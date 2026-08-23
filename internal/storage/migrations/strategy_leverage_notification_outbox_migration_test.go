package migrations_test

import (
	"database/sql"
	"testing"
)

func TestStrategyLeverageNotificationOutboxMigrationFreshBootstrap(t *testing.T) {
	db := newMigrationTestDatabase(t)
	applyMigrationFiles(t, db,
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
		"0002_spot_risk_facts.sql",
		"0003_spot_reconciliation_repair.sql",
		"0004_spot_close_reconciliation_pending.sql",
		"0005_runtime_indicator_v2.sql",
		"0006_strategy_owned_futures_leverage.sql",
		"0007_strategy_leverage_notification_outbox.sql",
	)
	assertStrategyLeverageNotificationOutbox(t, db)
}

func TestStrategyLeverageNotificationOutboxMigrationIncrementalUpgrade(t *testing.T) {
	db := newMigrationTestDatabase(t)
	applyMigrationFiles(t, db,
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
		"0002_spot_risk_facts.sql",
		"0003_spot_reconciliation_repair.sql",
		"0004_spot_close_reconciliation_pending.sql",
		"0005_runtime_indicator_v2.sql",
		"0006_strategy_owned_futures_leverage.sql",
	)
	applyMigrationFiles(t, db, "0007_strategy_leverage_notification_outbox.sql")
	assertStrategyLeverageNotificationOutbox(t, db)
}

func assertStrategyLeverageNotificationOutbox(t *testing.T, db *sql.DB) {
	t.Helper()
	var table string
	if err := db.QueryRow(`SELECT COALESCE(to_regclass('public.strategy_leverage_notification_outbox')::text, '')`).Scan(&table); err != nil || table == "" {
		t.Fatalf("strategy_leverage_notification_outbox table=%q err=%v", table, err)
	}
}
