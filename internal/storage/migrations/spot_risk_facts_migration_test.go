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

func TestSpotRiskFactsMigrationFreshBootstrap(t *testing.T) {
	db := newMigrationTestDatabase(t)
	applyMigrationFiles(t, db, "0000_create_schema_migrations.sql", "0001_current_schema_baseline.sql", "0002_spot_risk_facts.sql")
	assertSpotRiskFactsTable(t, db)
}

func TestSpotRiskFactsMigrationPopulatedUpgrade(t *testing.T) {
	db := newMigrationTestDatabase(t)
	applyMigrationFiles(t, db, "0000_create_schema_migrations.sql", "0001_current_schema_baseline.sql")
	_, err := db.Exec(`INSERT INTO strategy_sessions (
		session_id, portfolio_id, user_id, strategy_id, environment, status, leverage
	) VALUES ('existing-session', 11, 22, 33, 0, 3, 1)`)
	if err != nil {
		t.Fatalf("seed historical 0001 database: %v", err)
	}
	applyMigrationFiles(t, db, "0002_spot_risk_facts.sql")
	assertSpotRiskFactsTable(t, db)
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM strategy_sessions WHERE session_id='existing-session'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("historical session after upgrade count=%d err=%v", count, err)
	}
}

func newMigrationTestDatabase(t *testing.T) *sql.DB {
	t.Helper()
	adminDSN := strings.TrimSpace(os.Getenv("HUSHINE_TEST_PG_ADMIN_DSN"))
	if adminDSN == "" {
		t.Skip("HUSHINE_TEST_PG_ADMIN_DSN is required for migration acceptance tests")
	}
	admin, err := sql.Open("postgres", adminDSN)
	if err != nil {
		t.Fatalf("open migration admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := admin.PingContext(ctx); err != nil {
		t.Fatalf("HUSHINE_TEST_PG_ADMIN_DSN is set but unavailable: %v", err)
	}
	databaseName := fmt.Sprintf("hushine_spot_migration_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, `CREATE DATABASE `+quoteMigrationIdentifier(databaseName)); err != nil {
		t.Fatalf("create migration database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1`, databaseName)
		_, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + quoteMigrationIdentifier(databaseName))
	})

	testDSN, err := migrationDatabaseDSN(adminDSN, databaseName)
	if err != nil {
		t.Fatalf("build migration database DSN: %v", err)
	}
	db, err := sql.Open("postgres", testDSN)
	if err != nil {
		t.Fatalf("open migration database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("connect migration database: %v", err)
	}
	return db
}

func applyMigrationFiles(t *testing.T, db *sql.DB, names ...string) {
	t.Helper()
	for _, name := range names {
		raw, err := os.ReadFile(filepath.Clean(name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if _, err := db.Exec(string(raw)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
}

func assertSpotRiskFactsTable(t *testing.T, db *sql.DB) {
	t.Helper()
	var table string
	if err := db.QueryRow(`SELECT COALESCE(to_regclass('public.spot_session_risk_facts')::text, '')`).Scan(&table); err != nil || table == "" {
		t.Fatalf("spot_session_risk_facts table=%q err=%v", table, err)
	}
}

func migrationDatabaseDSN(adminDSN, databaseName string) (string, error) {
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

func TestMigrationDatabaseDSNSupportsURLAndKeywordForms(t *testing.T) {
	for _, test := range []struct {
		name  string
		admin string
		want  string
	}{
		{name: "url", admin: "postgres://postgres@127.0.0.1/postgres?sslmode=disable", want: "postgres://postgres@127.0.0.1/hushine_test?sslmode=disable"},
		{name: "keyword", admin: "host=127.0.0.1 user=postgres dbname=postgres sslmode=disable", want: "host=127.0.0.1 user=postgres dbname=postgres sslmode=disable dbname=hushine_test"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := migrationDatabaseDSN(test.admin, "hushine_test")
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("database DSN = %q, want %q", got, test.want)
			}
		})
	}
}

func quoteMigrationIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}
