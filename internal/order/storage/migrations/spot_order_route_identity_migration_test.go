package migrations_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"
)

func TestSpotOrderRouteIdentityMigrationFreshBootstrap(t *testing.T) {
	db := newOrderMigrationTestDatabase(t)
	applyOrderMigrationFiles(t, db,
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
		"0002_spot_order_route_identity.sql",
	)
	assertOrderSpotSchema(t, db)
	assertMigrationLedgerOnce(t, db, "0002_spot_order_route_identity.sql")
}

func TestSpotOrderRouteIdentityMigrationPopulatedUpgrade(t *testing.T) {
	db := newOrderMigrationTestDatabase(t)
	applyOrderMigrationFiles(t, db,
		"0000_create_schema_migrations.sql",
		"0001_current_schema_baseline.sql",
	)
	fixture, err := os.ReadFile(filepath.Join("testdata", "order_pre_spot_fixture.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(fixture)); err != nil {
		t.Fatalf("seed pre-Spot fixture: %v", err)
	}
	applyOrderMigrationFiles(t, db, "0002_spot_order_route_identity.sql")

	assertOrderSpotSchema(t, db)
	assertMigrationLedgerOnce(t, db, "0002_spot_order_route_identity.sql")
	var quote, cumulative, symbol, feeAsset string
	if err := db.QueryRow(`
		SELECT f.quote_qty::text, o.cumulative_quote_qty::text, e.symbol, f.fee_asset
		FROM order_fills f
		JOIN orders o ON o.order_id=f.order_id
		JOIN order_lifecycle_events e ON e.order_id=o.order_id
		WHERE f.fill_id='historical-fill-btc'`).Scan(&quote, &cumulative, &symbol, &feeAsset); err != nil {
		t.Fatal(err)
	}
	if quote != "90071992.547409930000000000" || cumulative != quote || symbol != "BTCUSDT" || feeAsset != "BNB" {
		t.Fatalf("history changed quote=%q cumulative=%q symbol=%q fee=%q", quote, cumulative, symbol, feeAsset)
	}

	seedSecondRouteWithSameExchangeIDs(t, db)
	var identities int
	if err := db.QueryRow(`SELECT COUNT(*) FROM order_fill_identities WHERE venue_id=22 AND exchange_order_id='1001' AND exchange_trade_id='9001'`).Scan(&identities); err != nil {
		t.Fatal(err)
	}
	if identities != 2 {
		t.Fatalf("route-qualified identities=%d, want BTCUSDT and ETHUSDT", identities)
	}
	result, err := db.Exec(`INSERT INTO order_fill_identities (
		venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id, fill_id, order_id
	) VALUES (22,1,1,'BTCUSDT','1001','9001','duplicate','historical-order-btc')
	ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatal(err)
	}
	if affected, _ := result.RowsAffected(); affected != 0 {
		t.Fatalf("same-route replay inserted %d rows", affected)
	}
	if _, err := db.Exec(`INSERT INTO order_lifecycle_events (
		portfolio_id, venue_id, event_type, occurred_at, environment, exchange, market,
		symbol, exchange_order_id, exchange_trade_id, event_identity
	) VALUES (11,22,'terminal',NOW(),1,1,1,'BTCUSDT','1002',NULL,'state-only-btc')`); err != nil {
		t.Fatalf("insert empty-trade state event: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM order_fill_identities`).Scan(&identities); err != nil || identities != 2 {
		t.Fatalf("state-only event created fill identity count=%d err=%v", identities, err)
	}
}

func newOrderMigrationTestDatabase(t *testing.T) *sql.DB {
	t.Helper()
	adminDSN := strings.TrimSpace(os.Getenv("HUSHINE_TEST_PG_ADMIN_DSN"))
	if adminDSN == "" {
		t.Skip("HUSHINE_TEST_PG_ADMIN_DSN is required for order migration acceptance tests")
	}
	admin, err := sql.Open("postgres", adminDSN)
	if err != nil {
		t.Fatalf("open order migration admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := admin.PingContext(ctx); err != nil {
		t.Fatalf("HUSHINE_TEST_PG_ADMIN_DSN is set but unavailable: %v", err)
	}
	databaseName := fmt.Sprintf("hushine_spot_order_acceptance_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, `CREATE DATABASE `+quoteOrderMigrationIdentifier(databaseName)); err != nil {
		t.Fatalf("create order migration database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1`, databaseName)
		_, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + quoteOrderMigrationIdentifier(databaseName))
	})
	testDSN, err := orderMigrationDatabaseDSN(adminDSN, databaseName)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("postgres", testDSN)
	if err != nil {
		t.Fatalf("open order migration database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect order migration database: %v", err)
	}
	return db
}

func applyOrderMigrationFiles(t *testing.T, db *sql.DB, names ...string) {
	t.Helper()
	for _, name := range names {
		raw, err := os.ReadFile(filepath.Clean(name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("begin %s: %v", name, err)
		}
		if _, err := tx.Exec(string(raw)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("apply %s: %v", name, err)
		}
		if _, err := tx.Exec(`INSERT INTO schema_migrations(filename) VALUES($1) ON CONFLICT DO NOTHING`, name); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record %s: %v", name, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit %s: %v", name, err)
		}
	}
}

func assertOrderSpotSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, column := range []struct{ table, name string }{
		{"orders", "cumulative_quote_qty"},
		{"order_fills", "quote_qty"},
		{"order_fills", "quote_qty_unresolved"},
		{"order_lifecycle_events", "symbol"},
	} {
		var exists bool
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 AND column_name=$2)`, column.table, column.name).Scan(&exists); err != nil || !exists {
			t.Fatalf("column %s.%s exists=%t err=%v", column.table, column.name, exists, err)
		}
	}
	var identitiesTable string
	if err := db.QueryRow(`SELECT COALESCE(to_regclass('public.order_fill_identities')::text,'')`).Scan(&identitiesTable); err != nil || identitiesTable == "" {
		t.Fatalf("order_fill_identities=%q err=%v", identitiesTable, err)
	}
	for index, want := range map[string]bool{
		"uidx_order_lifecycle_exchange_trade":       false,
		"uidx_order_lifecycle_event_identity":       false,
		"uidx_order_lifecycle_exchange_trade_route": true,
		"uidx_order_lifecycle_event_identity_route": true,
	} {
		var exists bool
		if err := db.QueryRow(`SELECT to_regclass('public.' || $1) IS NOT NULL`, index).Scan(&exists); err != nil || exists != want {
			t.Fatalf("index %s exists=%t want=%t err=%v", index, exists, want, err)
		}
	}
}

func assertMigrationLedgerOnce(t *testing.T, db *sql.DB, filename string) {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE filename=$1`, filename).Scan(&count); err != nil || count != 1 {
		t.Fatalf("ledger %s count=%d err=%v", filename, count, err)
	}
}

func seedSecondRouteWithSameExchangeIDs(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.Exec(`
		INSERT INTO order_intents (intent_id,time,updated_at,portfolio_id,venue_id,user_id,environment,exchange,market,symbol,side,order_type,requested_qty,status)
		VALUES ('historical-intent-eth',NOW(),NOW(),11,22,33,1,1,1,'ETHUSDT',1,2,1,1);
		INSERT INTO order_attempts (attempt_id,intent_id,time,updated_at,client_order_id,status)
		VALUES ('historical-attempt-eth','historical-intent-eth',NOW(),NOW(),'historical-client-eth',2);
		INSERT INTO orders (order_id,exchange_order_id,client_order_id,attempt_id,intent_id,orig_qty,executed_qty,remaining_qty,avg_price,status,time,updated_at,recovery_status)
		VALUES ('historical-order-eth','1001','historical-client-eth','historical-attempt-eth','historical-intent-eth',1,1,0,2000,3,NOW(),NOW(),'FILLED');
		INSERT INTO order_fills (time,fill_id,exchange_trade_id,order_id,exchange_order_id,attempt_id,intent_id,qty,fill_price,fee,fee_asset,quote_qty,quote_qty_unresolved,status)
		VALUES (NOW(),'historical-fill-eth','9001','historical-order-eth','1001','historical-attempt-eth','historical-intent-eth',1,2000,0.8,'USDT',2000,false,1);
		INSERT INTO order_fill_identities (venue_id,exchange,market,symbol,exchange_order_id,exchange_trade_id,fill_id,order_id)
		VALUES (22,1,1,'ETHUSDT','1001','9001','historical-fill-eth','historical-order-eth');
		INSERT INTO order_lifecycle_events (portfolio_id,venue_id,intent_id,attempt_id,order_id,exchange_order_id,exchange_trade_id,event_type,occurred_at,environment,exchange,market,symbol,event_identity)
		VALUES (11,22,'historical-intent-eth','historical-attempt-eth','historical-order-eth','1001','9001','fill',NOW(),1,1,1,'ETHUSDT','historical-event-eth');
	`)
	if err != nil {
		t.Fatalf("seed same IDs on ETHUSDT route: %v", err)
	}
}

func orderMigrationDatabaseDSN(adminDSN, databaseName string) (string, error) {
	if !strings.Contains(adminDSN, "://") {
		return strings.TrimSpace(adminDSN) + " dbname=" + databaseName, nil
	}
	parsed, err := url.Parse(adminDSN)
	if err != nil {
		return "", err
	}
	parsed.Path = "/" + databaseName
	return parsed.String(), nil
}

func TestOrderMigrationDatabaseDSNSupportsURLAndKeywordForms(t *testing.T) {
	for _, test := range []struct {
		name  string
		admin string
		want  string
	}{
		{name: "url", admin: "postgres://postgres@127.0.0.1/postgres?sslmode=disable", want: "postgres://postgres@127.0.0.1/hushine_test?sslmode=disable"},
		{name: "keyword", admin: "host=127.0.0.1 user=postgres dbname=postgres sslmode=disable", want: "host=127.0.0.1 user=postgres dbname=postgres sslmode=disable dbname=hushine_test"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := orderMigrationDatabaseDSN(test.admin, "hushine_test")
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("database DSN = %q, want %q", got, test.want)
			}
		})
	}
}

func quoteOrderMigrationIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}
