// ensure-portfolio-db connects to PostgreSQL, creates database "portfolio" if missing, and applies SQL migrations.
//
// Usage:
//
//	go run ./cmd/ensure-portfolio-db
//	PGHOST=127.0.0.1 PGUSER=postgres PGPASSWORD=postgres go run ./cmd/ensure-portfolio-db
package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/lib/pq"
)

type migrationTransaction interface {
	Exec(query string, args ...any) (sql.Result, error)
	Commit() error
	Rollback() error
}

func main() {
	portfolioDatabase, err := run()
	if err != nil {
		fmt.Fprintf(os.Stderr, "ensure-portfolio-db: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(ensurePortfolioDBSuccessMessage(portfolioDatabase))
}

func run() (string, error) {
	ctx := context.Background()
	host := getenv("PGHOST", "127.0.0.1")
	port := getenv("PGPORT", "5432")
	user := getenv("PGUSER", "postgres")
	pass := getenv("PGPASSWORD", "postgres")
	dbnameAdmin := getenv("PGDATABASE_ADMIN", "postgres")
	portfolioDatabase := "portfolio"
	if configured, exists := os.LookupEnv("PGDATABASE_PORTFOLIO"); exists {
		portfolioDatabase = configured
	}
	portfolioDatabase, err := validatePortfolioDatabaseName(portfolioDatabase)
	if err != nil {
		return "", err
	}

	adminDSN := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, pass, dbnameAdmin)

	if err := func() error {
		admin, err := sql.Open("postgres", adminDSN)
		if err != nil {
			return fmt.Errorf("open admin: %w", err)
		}
		defer admin.Close()
		if err := admin.Ping(); err != nil {
			return fmt.Errorf("ping postgres: %w", err)
		}

		var exists bool
		if err := admin.QueryRow(
			`SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)`,
			portfolioDatabase,
		).Scan(&exists); err != nil {
			return fmt.Errorf("check database: %w", err)
		}
		if !exists {
			if _, err := admin.Exec(
				`CREATE DATABASE ` + pq.QuoteIdentifier(portfolioDatabase),
			); err != nil {
				return fmt.Errorf("CREATE DATABASE %s: %w", portfolioDatabase, err)
			}
			fmt.Println("created database:", portfolioDatabase)
		} else {
			fmt.Println("database", portfolioDatabase, "already exists")
		}
		return nil
	}(); err != nil {
		return "", err
	}

	accDSN := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, pass, portfolioDatabase)
	acc, err := sql.Open("postgres", accDSN)
	if err != nil {
		return "", fmt.Errorf("open portfolio db: %w", err)
	}
	defer acc.Close()
	if err := acc.Ping(); err != nil {
		return "", fmt.Errorf("ping %s: %w", portfolioDatabase, err)
	}

	root, err := findModuleRoot()
	if err != nil {
		return "", err
	}
	migDir := filepath.Join(root, "internal", "storage", "migrations")
	entries, err := os.ReadDir(migDir)
	if err != nil {
		return "", fmt.Errorf("read migrations: %w", err)
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		files = append(files, filepath.Join(migDir, e.Name()))
	}
	sort.Strings(files)

	for _, f := range files {
		base := filepath.Base(f)
		applied, err := migrationApplied(acc, base)
		if err != nil {
			return "", fmt.Errorf("check migration %s: %w", base, err)
		}
		if applied {
			fmt.Println("skipped:", base)
			continue
		}

		body, err := os.ReadFile(f)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", f, err)
		}
		sqlText := strings.TrimSpace(string(body))
		if sqlText == "" {
			continue
		}
		destructiveAuthorized, err := guardIndicatorV2Migration(
			ctx,
			base,
			portfolioDatabase,
			sqlIndicatorV2Inspector{db: acc},
			indicatorV2GuardOptions{
				Mode:                os.Getenv("HUSHINE_INDICATOR_V2_DESTRUCTIVE_MODE"),
				AcceptanceOwnerFile: os.Getenv("HUSHINE_INDICATOR_V2_ACCEPTANCE_OWNER_FILE"),
				PrecutoverSealFile:  os.Getenv("HUSHINE_INDICATOR_V2_PRECUTOVER_SEAL"),
				CurrentSHAsFile:     os.Getenv("HUSHINE_INDICATOR_V2_CURRENT_SHAS"),
			},
			fileIndicatorV2Verifier{},
		)
		if err != nil {
			return "", fmt.Errorf("guard migration %s: %w", base, err)
		}
		if destructiveAuthorized {
			sqlText = "SET LOCAL hushine.indicator_v2_cutover = 'approved';\n" + sqlText
		}
		if err := applyMigrationAtomically(func() (migrationTransaction, error) {
			return acc.Begin()
		}, base, sqlText); err != nil {
			return "", err
		}
		fmt.Println("applied:", base)
	}
	return portfolioDatabase, nil
}

func ensurePortfolioDBSuccessMessage(database string) string {
	return fmt.Sprintf(
		"ensure-portfolio-db: OK (database %s + migrations)",
		database,
	)
}

var portfolioDatabasePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

func validatePortfolioDatabaseName(name string) (string, error) {
	if !portfolioDatabasePattern.MatchString(name) {
		return "", fmt.Errorf(
			"PGDATABASE_PORTFOLIO must be a non-empty lowercase PostgreSQL identifier",
		)
	}
	return name, nil
}

func applyMigrationAtomically(begin func() (migrationTransaction, error), filename, sqlText string) (err error) {
	tx, err := begin()
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", filename, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	if _, err = tx.Exec(sqlText); err != nil {
		return fmt.Errorf("exec %s: %w", filename, err)
	}
	if _, err = tx.Exec(
		`INSERT INTO schema_migrations (filename) VALUES ($1) ON CONFLICT (filename) DO NOTHING`,
		filename,
	); err != nil {
		return fmt.Errorf("record migration %s: %w", filename, err)
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %s: %w", filename, err)
	}
	committed = true
	return nil
}

func migrationApplied(db *sql.DB, filename string) (bool, error) {
	var tableExists bool
	if err := db.QueryRow(`SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&tableExists); err != nil {
		return false, err
	}
	if !tableExists {
		return false, nil
	}

	var applied bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE filename = $1)`, filename).Scan(&applied); err != nil {
		return false, err
	}
	return applied, nil
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func findModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found from cwd")
		}
		dir = parent
	}
}
