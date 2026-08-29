package repository

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"

	"github.com/hushine-tech/core-service/internal/domain"
	orderrisk "github.com/hushine-tech/core-service/internal/order/risk"
	"github.com/hushine-tech/core-service/internal/reconciliation"
	"github.com/hushine-tech/golang-lib/middleware/sqlmiddleware"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

// TimescaleRepository implements Repository backed by TimescaleDB (PostgreSQL).
type TimescaleRepository struct {
	db      *sql.DB
	sqlExec *sqlmiddleware.Middleware
}

const strategyLaunchAdmissionLease = 5 * time.Minute

func (r *TimescaleRepository) SaveSpotRiskFact(ctx context.Context, record orderrisk.StoredSpotRiskFact) error {
	if strings.TrimSpace(record.SnapshotID) == "" || strings.TrimSpace(record.SessionID) == "" ||
		record.PortfolioID <= 0 || record.VenueID <= 0 || record.UserID <= 0 || strings.TrimSpace(record.Symbol) == "" {
		return fmt.Errorf("invalid Spot risk fact identity")
	}
	factsJSON, err := json.Marshal(record.Facts)
	if err != nil {
		return fmt.Errorf("encode Spot risk facts: %w", err)
	}
	_, err = r.sqlExec.ExecContext(ctx, `
		INSERT INTO spot_session_risk_facts (
			snapshot_id, session_id, portfolio_id, venue_id, user_id,
			exchange, environment, market, symbol, captured_at, facts_json
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb)
		ON CONFLICT DO NOTHING`,
		record.SnapshotID, record.SessionID, record.PortfolioID, record.VenueID, record.UserID,
		int16(record.Exchange), int16(record.Environment), int16(record.Market),
		strings.ToUpper(strings.TrimSpace(record.Symbol)), record.CapturedAt.UTC(), string(factsJSON),
	)
	if err != nil {
		return fmt.Errorf("save Spot risk facts: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) LoadSpotRiskFact(ctx context.Context, snapshotID string) (orderrisk.StoredSpotRiskFact, error) {
	var record orderrisk.StoredSpotRiskFact
	var exchange, environment, market int16
	var factsJSON []byte
	err := r.db.QueryRowContext(ctx, `
		SELECT snapshot_id, session_id, portfolio_id, venue_id, user_id,
		       exchange, environment, market, symbol, captured_at, facts_json
		FROM spot_session_risk_facts
		WHERE snapshot_id = $1`, strings.TrimSpace(snapshotID)).Scan(
		&record.SnapshotID, &record.SessionID, &record.PortfolioID, &record.VenueID, &record.UserID,
		&exchange, &environment, &market, &record.Symbol, &record.CapturedAt, &factsJSON,
	)
	if err == sql.ErrNoRows {
		return orderrisk.StoredSpotRiskFact{}, orderrisk.ErrSpotRiskFactNotFound
	}
	if err != nil {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("load Spot risk facts: %w", err)
	}
	record.Exchange = int32(exchange)
	record.Environment = int32(environment)
	record.Market = int32(market)
	if err := json.Unmarshal(factsJSON, &record.Facts); err != nil {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("decode Spot risk facts: %w", err)
	}
	return record, nil
}

func (r *TimescaleRepository) LoadSpotRiskFactForSessionRoute(
	ctx context.Context,
	sessionID string,
	userID, portfolioID, venueID int64,
	exchange, market int32,
	symbol string,
) (orderrisk.StoredSpotRiskFact, error) {
	var record orderrisk.StoredSpotRiskFact
	var storedExchange, environment, storedMarket int16
	var factsJSON []byte
	err := r.db.QueryRowContext(ctx, `
		SELECT snapshot_id, session_id, portfolio_id, venue_id, user_id,
		       exchange, environment, market, symbol, captured_at, facts_json
		FROM spot_session_risk_facts
		WHERE session_id=$1 AND user_id=$2 AND portfolio_id=$3 AND venue_id=$4
		  AND exchange=$5 AND market=$6 AND UPPER(symbol)=UPPER($7)
		ORDER BY captured_at DESC
		LIMIT 1`,
		strings.TrimSpace(sessionID), userID, portfolioID, venueID,
		exchange, market, strings.TrimSpace(symbol),
	).Scan(
		&record.SnapshotID, &record.SessionID, &record.PortfolioID, &record.VenueID, &record.UserID,
		&storedExchange, &environment, &storedMarket, &record.Symbol, &record.CapturedAt, &factsJSON,
	)
	if err == sql.ErrNoRows {
		return orderrisk.StoredSpotRiskFact{}, orderrisk.ErrSpotRiskFactNotFound
	}
	if err != nil {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("load Session Spot risk facts: %w", err)
	}
	record.Exchange = int32(storedExchange)
	record.Environment = int32(environment)
	record.Market = int32(storedMarket)
	if err := json.Unmarshal(factsJSON, &record.Facts); err != nil {
		return orderrisk.StoredSpotRiskFact{}, fmt.Errorf("decode Session Spot risk facts: %w", err)
	}
	return record, nil
}

// NewTimescaleRepository opens a connection to TimescaleDB, runs migrations, and returns the repo.
func NewTimescaleRepository(dsn string, logger elog.Logger) (*TimescaleRepository, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open timescaledb: %w", err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping timescaledb: %w", err)
	}

	repo := &TimescaleRepository{
		db:      db,
		sqlExec: sqlmiddleware.New(db, logger),
	}
	if err := repo.runMigrations(); err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	return repo, nil
}

func (r *TimescaleRepository) runMigrations() error {
	migrationsDir, err := resolveMigrationsDir()
	if err != nil {
		return err
	}
	if _, err := r.db.Exec(`
		CREATE TABLE IF NOT EXISTS schema_migrations (
			filename TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`); err != nil {
		return fmt.Errorf("ensure schema_migrations: %w", err)
	}
	applied, err := r.appliedMigrationSet()
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(migrationsDir)
	if err != nil {
		return fmt.Errorf("read migrations dir %s: %w", migrationsDir, err)
	}

	files := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, filepath.Join(migrationsDir, e.Name()))
		}
	}
	sort.Strings(files)

	for _, f := range files {
		name := filepath.Base(f)
		if applied[name] {
			continue
		}
		content, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", f, err)
		}
		tx, err := r.db.BeginTx(context.Background(), nil)
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", f, err)
		}
		if _, err := tx.ExecContext(context.Background(), string(content)); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("exec migration %s: %w", f, err)
		}
		if _, err := tx.ExecContext(context.Background(),
			`INSERT INTO schema_migrations (filename) VALUES ($1)`, name); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %s: %w", f, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %s: %w", f, err)
		}
	}
	return nil
}

func (r *TimescaleRepository) appliedMigrationSet() (map[string]bool, error) {
	rows, err := r.db.Query(`SELECT filename FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("list applied migrations: %w", err)
	}
	defer rows.Close()

	out := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan applied migration: %w", err)
		}
		out[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applied migrations: %w", err)
	}
	return out, nil
}

// resolveMigrationsDir finds internal/storage/migrations from module root (works when cwd is not repo root, e.g. go test).
func resolveMigrationsDir() (string, error) {
	if d := strings.TrimSpace(os.Getenv("PORTFOLIO_SERVICE_MIGRATIONS")); d != "" {
		return d, nil
	}
	rel := filepath.Join("internal", "storage", "migrations")
	if _, err := os.Stat(rel); err == nil {
		return rel, nil
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("migrations: getwd: %w", err)
	}
	for {
		candidate := filepath.Join(dir, "internal", "storage", "migrations")
		if st, err := os.Stat(candidate); err == nil && st.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("migrations: cannot find internal/storage/migrations (set PORTFOLIO_SERVICE_MIGRATIONS)")
		}
		dir = parent
	}
}

// --- User management ---

func (r *TimescaleRepository) CreateUser(ctx context.Context, user domain.User) (domain.User, error) {
	var created domain.User
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO users (username, password_hash, created_at)
		VALUES ($1, $2, $3)
		RETURNING id, username, password_hash, created_at, plan_code`,
		user.Username, user.PasswordHash, user.CreatedAt,
	).Scan(&created.ID, &created.Username, &created.PasswordHash, &created.CreatedAt, &created.PlanCode)
	if err != nil {
		return domain.User{}, err
	}
	return created, nil
}

func (r *TimescaleRepository) GetUserByUsername(ctx context.Context, username string) (domain.User, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, username, password_hash, created_at, plan_code
		FROM users WHERE username = $1`, username)

	var user domain.User
	if err := row.Scan(&user.ID, &user.Username, &user.PasswordHash, &user.CreatedAt, &user.PlanCode); err != nil {
		if err == sql.ErrNoRows {
			return domain.User{}, ErrNotFound
		}
		return domain.User{}, err
	}
	return user, nil
}

// GetUser fetches a user row by id. Used by control-panel-service for plan
// resolution; password_hash is intentionally NOT scanned and stays out of
// the returned struct (caller has no use for it).
func (r *TimescaleRepository) GetUser(ctx context.Context, userID int64) (domain.User, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, username, created_at, plan_code
		FROM users WHERE id = $1`, userID)
	var user domain.User
	if err := row.Scan(&user.ID, &user.Username, &user.CreatedAt, &user.PlanCode); err != nil {
		if err == sql.ErrNoRows {
			return domain.User{}, ErrNotFound
		}
		return domain.User{}, err
	}
	return user, nil
}

// --- Portfolio management ---

// CreatePortfolio inserts a new portfolio and returns the auto-assigned BIGINT ID.
func (r *TimescaleRepository) CreatePortfolio(ctx context.Context, a domain.Portfolio) (int64, error) {
	var newID int64
	env := normalizePortfolioEnvironment(a)
	status := a.Status
	if status == 0 {
		status = domain.PortfolioStatusActive
	}
	createdAt := a.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO portfolios (user_id, name, description, environment, status, slippage_bps, default_fee_rate, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
		RETURNING portfolio_id`,
		a.UserID, a.Name, a.Description, int16(env), int16(status), a.SlippageBps, a.DefaultFeeRate, createdAt,
	).Scan(&newID)
	if err != nil {
		if isUniqueViolation(err) {
			return 0, ErrConflict
		}
		return 0, err
	}
	return newID, nil
}

func (r *TimescaleRepository) GetPortfolio(ctx context.Context, portfolioID, userID int64) (domain.Portfolio, error) {
	query := `
		SELECT portfolio_id, user_id, name, description, environment, status, slippage_bps, default_fee_rate, created_at,
		       snapshot_json, total_value, wallet_balance, available_balance, state_updated_at
		FROM portfolios WHERE portfolio_id = $1`
	args := []any{portfolioID}
	if userID > 0 {
		query += " AND user_id = $2"
		args = append(args, userID)
	}
	row := r.db.QueryRowContext(ctx, query, args...)
	return scanPortfolio(row)
}

func (r *TimescaleRepository) ListPortfolios(ctx context.Context, userID int64) ([]domain.Portfolio, error) {
	query := `
		SELECT portfolio_id, user_id, name, description, environment, status, slippage_bps, default_fee_rate, created_at,
		       snapshot_json, total_value, wallet_balance, available_balance, state_updated_at
		FROM portfolios`
	args := []any{}
	if userID > 0 {
		args = append(args, userID)
		query += " WHERE user_id = $1"
	}
	query += " ORDER BY created_at DESC"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var portfolios []domain.Portfolio
	for rows.Next() {
		a, err := scanPortfolio(rows)
		if err != nil {
			return nil, err
		}
		portfolios = append(portfolios, a)
	}
	return portfolios, rows.Err()
}

func normalizePage(limit, offset int) (int, int) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

func (r *TimescaleRepository) ListPortfoliosPage(ctx context.Context, userID int64, limit, offset int) ([]domain.Portfolio, PageMeta, error) {
	limit, offset = normalizePage(limit, offset)
	where := ""
	args := []any{}
	if userID > 0 {
		args = append(args, userID)
		where = " WHERE user_id = $1"
	}

	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM portfolios"+where, args...).Scan(&total); err != nil {
		return nil, PageMeta{}, err
	}

	listArgs := append([]any{}, args...)
	listArgs = append(listArgs, limit+1, offset)
	query := `
		SELECT portfolio_id, user_id, name, description, environment, status, slippage_bps, default_fee_rate, created_at,
		       snapshot_json, total_value, wallet_balance, available_balance, state_updated_at
		FROM portfolios` + where + fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(listArgs)-1, len(listArgs))
	rows, err := r.db.QueryContext(ctx, query, listArgs...)
	if err != nil {
		return nil, PageMeta{}, err
	}
	defer rows.Close()

	var portfolios []domain.Portfolio
	for rows.Next() {
		a, err := scanPortfolio(rows)
		if err != nil {
			return nil, PageMeta{}, err
		}
		portfolios = append(portfolios, a)
	}
	if err := rows.Err(); err != nil {
		return nil, PageMeta{}, err
	}
	hasMore := len(portfolios) > limit
	if hasMore {
		portfolios = portfolios[:limit]
	}
	return portfolios, PageMeta{Total: total, HasMore: hasMore}, nil
}

// scanPortfolio scans a single portfolio row (supports both *sql.Row and *sql.Rows via the scanner interface).
func scanPortfolio(s interface {
	Scan(...any) error
}) (domain.Portfolio, error) {
	var a domain.Portfolio
	var env, status int16
	var snapshotRaw []byte
	var stateUpdatedAt sql.NullTime
	if err := s.Scan(
		&a.PortfolioID, &a.UserID, &a.Name, &a.Description, &env, &status, &a.SlippageBps, &a.DefaultFeeRate, &a.CreatedAt,
		&snapshotRaw,
		&a.TotalValue, &a.WalletBalance, &a.AvailableBalance, &stateUpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.Portfolio{}, ErrNotFound
		}
		return domain.Portfolio{}, err
	}
	a.Environment = domain.Environment(env)
	a.Status = domain.PortfolioStatus(status)
	if stateUpdatedAt.Valid {
		t := stateUpdatedAt.Time
		a.StateUpdatedAt = &t
	}
	if len(snapshotRaw) > 0 {
		snapshot, err := unmarshalPortfolioSnapshotJSON(snapshotRaw, "portfolio snapshot_json")
		if err != nil {
			return domain.Portfolio{}, err
		}
		a.FuturesJSON = &snapshot.Futures
		a.SpotJSON = &snapshot.Spot
	}
	return a, nil
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "violates unique")
}

type portfolioSnapshotJSON struct {
	Futures domain.FuturesWallet `json:"futures"`
	Spot    domain.SpotWallet    `json:"spot"`
}

func marshalPortfolioSnapshotJSON(snapshot portfolioSnapshotJSON) ([]byte, error) {
	if err := snapshot.Spot.Validate(); err != nil {
		return nil, fmt.Errorf("validate Spot wallet: %w", err)
	}
	return json.Marshal(snapshot)
}

func unmarshalPortfolioSnapshotJSON(raw []byte, source string) (portfolioSnapshotJSON, error) {
	var snapshot portfolioSnapshotJSON
	if err := decodePersistedJSON(raw, &snapshot, source); err != nil {
		return portfolioSnapshotJSON{}, err
	}
	if err := snapshot.Spot.Validate(); err != nil {
		return portfolioSnapshotJSON{}, fmt.Errorf("validate %s Spot wallet: %w", source, err)
	}
	return snapshot, nil
}

func decodePersistedJSON(raw []byte, destination any, source string) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return fmt.Errorf("decode %s: %w", source, err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("decode %s: multiple JSON documents", source)
		}
		return fmt.Errorf("decode %s trailing data: %w", source, err)
	}
	return nil
}

type reconciliationPortfolioDiffJSON struct {
	ExchangeSnapshot domain.OnlinePortfolioInfo `json:"exchange_snapshot"`
	LocalSnapshot    domain.OnlinePortfolioInfo `json:"local_snapshot"`
	FieldDiffs       []domain.FieldDiff         `json:"field_diffs"`
	AdvisoryDiffs    []domain.FieldDiff         `json:"advisory_diffs"`
	FailureCause     string                     `json:"failure_cause,omitempty"`
}

type reconciliationVenueDiffJSON []domain.VenueReconciliationDiff

func unmarshalReconciliationPortfolioDiffJSON(raw []byte, source string) (reconciliationPortfolioDiffJSON, error) {
	var diff reconciliationPortfolioDiffJSON
	if err := decodePersistedJSON(raw, &diff, source); err != nil {
		return reconciliationPortfolioDiffJSON{}, err
	}
	return diff, nil
}

func unmarshalReconciliationVenueDiffJSON(raw []byte, source string) (reconciliationVenueDiffJSON, error) {
	var diffs reconciliationVenueDiffJSON
	if err := decodePersistedJSON(raw, &diffs, source); err != nil {
		return nil, err
	}
	return diffs, nil
}

func validateReconciliationSpotSnapshots(run domain.ReconciliationRun) error {
	if err := run.ExchangeSnapshot.Spot.Validate(); err != nil {
		return fmt.Errorf("validate exchange Portfolio Spot wallet: %w", err)
	}
	if err := run.LocalSnapshot.Spot.Validate(); err != nil {
		return fmt.Errorf("validate local Portfolio Spot wallet: %w", err)
	}
	for i, venueDiff := range run.VenueDiffs {
		if err := venueDiff.ExchangeSnapshot.Spot.Validate(); err != nil {
			return fmt.Errorf("validate Venue diff %d exchange Spot wallet: %w", i, err)
		}
		if err := venueDiff.LocalSnapshot.Spot.Validate(); err != nil {
			return fmt.Errorf("validate Venue diff %d local Spot wallet: %w", i, err)
		}
	}
	return nil
}

func normalizePortfolioEnvironment(a domain.Portfolio) domain.Environment {
	switch a.Environment {
	case domain.EnvironmentDemo, domain.EnvironmentLive:
		return a.Environment
	default:
		return domain.EnvironmentBacktest
	}
}

// --- Venue management ---

func (r *TimescaleRepository) CreateVenue(ctx context.Context, venue domain.Venue) (domain.Venue, error) {
	if err := venue.ValidateMarketModes(); err != nil {
		return domain.Venue{}, err
	}
	status := venue.Status
	if status == 0 {
		status = domain.VenueStatusActive
	}
	keyVersion := strings.TrimSpace(venue.CredentialKeyVersion)
	if keyVersion == "" {
		keyVersion = "v1"
	}
	row := r.db.QueryRowContext(ctx, `
		INSERT INTO venues (
			user_id, portfolio_id, exchange, market, environment, status,
			display_name, description, api_key, credential_info, credential_key_version,
			credential_fingerprint, margin_mode, position_mode
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		RETURNING venue_id, user_id, portfolio_id, exchange, market, environment, status,
		          display_name, description, api_key, credential_info, credential_key_version,
		          credential_fingerprint, margin_mode, position_mode, created_at, updated_at,
		          last_used_at, archived_at, archived_reason`,
		venue.UserID, venue.PortfolioID, int16(venue.Exchange), int16(venue.Market), int16(venue.Environment), int16(status),
		venue.DisplayName, venue.Description, venue.APIKey, venue.CredentialInfo, keyVersion,
		venue.CredentialFingerprint, int16(venue.MarginMode), int16(venue.PositionMode))
	created, err := scanVenue(row)
	if err != nil {
		if isUniqueViolation(err) {
			return domain.Venue{}, ErrConflict
		}
		return domain.Venue{}, err
	}
	return created, nil
}

func (r *TimescaleRepository) GetVenue(ctx context.Context, venueID, userID int64) (domain.Venue, error) {
	query := venueSelectSQL + ` WHERE venue_id = $1`
	args := []any{venueID}
	if userID > 0 {
		args = append(args, userID)
		query += " AND user_id = $2"
	}
	return scanVenue(r.db.QueryRowContext(ctx, query, args...))
}

func (r *TimescaleRepository) ListVenues(ctx context.Context, userID, portfolioID int64, includeUnbound bool, includeInactive bool, limit, offset int) ([]domain.Venue, PageMeta, error) {
	limit, offset = normalizePage(limit, offset)
	where := " WHERE user_id = $1"
	args := []any{userID}
	if portfolioID > 0 {
		args = append(args, portfolioID)
		if includeUnbound {
			where += fmt.Sprintf(" AND (portfolio_id = $%d OR portfolio_id IS NULL)", len(args))
		} else {
			where += fmt.Sprintf(" AND portfolio_id = $%d", len(args))
		}
	} else if !includeUnbound {
		where += " AND portfolio_id IS NOT NULL"
	}
	if !includeInactive {
		where += fmt.Sprintf(" AND status = %d", domain.VenueStatusActive)
	}

	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM venues"+where, args...).Scan(&total); err != nil {
		return nil, PageMeta{}, err
	}
	listArgs := append([]any{}, args...)
	listArgs = append(listArgs, limit+1, offset)
	rows, err := r.db.QueryContext(ctx, venueSelectSQL+where+fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(listArgs)-1, len(listArgs)), listArgs...)
	if err != nil {
		return nil, PageMeta{}, err
	}
	defer rows.Close()
	venues := make([]domain.Venue, 0, limit)
	for rows.Next() {
		venue, err := scanVenue(rows)
		if err != nil {
			return nil, PageMeta{}, err
		}
		venues = append(venues, venue)
	}
	if err := rows.Err(); err != nil {
		return nil, PageMeta{}, err
	}
	hasMore := len(venues) > limit
	if hasMore {
		venues = venues[:limit]
	}
	return venues, PageMeta{Total: total, HasMore: hasMore}, nil
}

func (r *TimescaleRepository) BindVenue(ctx context.Context, userID, portfolioID, venueID int64, reason string) (domain.Venue, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Venue{}, err
	}
	defer tx.Rollback() //nolint:errcheck

	portfolioEnv, err := lockPortfolioEnvironment(ctx, tx, userID, portfolioID)
	if err != nil {
		return domain.Venue{}, err
	}
	if err := ensureNoActivePortfolioSessions(ctx, tx, userID, portfolioID); err != nil {
		return domain.Venue{}, err
	}
	venue, err := scanVenue(tx.QueryRowContext(ctx, venueSelectSQL+` WHERE venue_id = $1 AND user_id = $2 FOR UPDATE`, venueID, userID))
	if err != nil {
		return domain.Venue{}, err
	}
	if venue.Environment != portfolioEnv || venue.Status != domain.VenueStatusActive {
		return domain.Venue{}, ErrConflict
	}
	if venue.PortfolioID != nil && *venue.PortfolioID != portfolioID {
		if err := ensureNoActivePortfolioSessions(ctx, tx, userID, *venue.PortfolioID); err != nil {
			return domain.Venue{}, err
		}
	}
	oldPortfolioID := venue.PortfolioID
	updated, err := scanVenue(tx.QueryRowContext(ctx, `
		UPDATE venues
		SET portfolio_id = $1, updated_at = NOW()
		WHERE venue_id = $2 AND user_id = $3
		RETURNING venue_id, user_id, portfolio_id, exchange, market, environment, status,
		          display_name, description, api_key, credential_info, credential_key_version,
		          credential_fingerprint, margin_mode, position_mode, created_at, updated_at,
		          last_used_at, archived_at, archived_reason`, portfolioID, venueID, userID))
	if err != nil {
		if isUniqueViolation(err) {
			return domain.Venue{}, ErrConflict
		}
		return domain.Venue{}, err
	}
	if oldPortfolioID != nil && *oldPortfolioID != portfolioID {
		if err := insertVenueEvent(ctx, tx, venueID, oldPortfolioID, userID, 2, reason); err != nil {
			return domain.Venue{}, err
		}
	}
	if err := insertVenueEvent(ctx, tx, venueID, &portfolioID, userID, 1, reason); err != nil {
		return domain.Venue{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE venue_wallet_states SET portfolio_id = $1 WHERE venue_id = $2`, portfolioID, venueID); err != nil {
		return domain.Venue{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Venue{}, err
	}
	return updated, nil
}

func (r *TimescaleRepository) ReleaseVenue(ctx context.Context, userID, venueID int64, reason string) (domain.Venue, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Venue{}, err
	}
	defer tx.Rollback() //nolint:errcheck

	venue, err := scanVenue(tx.QueryRowContext(ctx, venueSelectSQL+` WHERE venue_id = $1 AND user_id = $2 FOR UPDATE`, venueID, userID))
	if err != nil {
		return domain.Venue{}, err
	}
	if venue.PortfolioID != nil {
		if err := ensureNoActivePortfolioSessions(ctx, tx, userID, *venue.PortfolioID); err != nil {
			return domain.Venue{}, err
		}
	}
	oldPortfolioID := venue.PortfolioID
	updated, err := scanVenue(tx.QueryRowContext(ctx, `
		UPDATE venues
		SET portfolio_id = NULL, updated_at = NOW()
		WHERE venue_id = $1 AND user_id = $2
		RETURNING venue_id, user_id, portfolio_id, exchange, market, environment, status,
		          display_name, description, api_key, credential_info, credential_key_version,
		          credential_fingerprint, margin_mode, position_mode, created_at, updated_at,
		          last_used_at, archived_at, archived_reason`, venueID, userID))
	if err != nil {
		return domain.Venue{}, err
	}
	if err := insertVenueEvent(ctx, tx, venueID, oldPortfolioID, userID, 2, reason); err != nil {
		return domain.Venue{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE venue_wallet_states SET portfolio_id = NULL WHERE venue_id = $1`, venueID); err != nil {
		return domain.Venue{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.Venue{}, err
	}
	return updated, nil
}

func (r *TimescaleRepository) ArchiveVenue(ctx context.Context, userID, venueID int64, reason string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	venue, err := scanVenue(tx.QueryRowContext(ctx, venueSelectSQL+` WHERE venue_id = $1 AND user_id = $2 FOR UPDATE`, venueID, userID))
	if err != nil {
		return err
	}
	if venue.PortfolioID != nil {
		if err := ensureNoActivePortfolioSessions(ctx, tx, userID, *venue.PortfolioID); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE venues
		SET portfolio_id = NULL, status = $1, archived_at = NOW(), archived_reason = $2, updated_at = NOW()
		WHERE venue_id = $3 AND user_id = $4`,
		int16(domain.VenueStatusArchived), reason, venueID, userID); err != nil {
		return err
	}
	if err := insertVenueEvent(ctx, tx, venueID, venue.PortfolioID, userID, 3, reason); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM venue_wallet_states WHERE venue_id = $1`, venueID); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *TimescaleRepository) ListActivePortfolioVenues(ctx context.Context, userID, portfolioID int64) ([]domain.Venue, error) {
	rows, err := r.db.QueryContext(ctx, venueSelectSQL+` WHERE user_id = $1 AND portfolio_id = $2 AND status = $3 ORDER BY exchange, market`,
		userID, portfolioID, int16(domain.VenueStatusActive))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var venues []domain.Venue
	for rows.Next() {
		venue, err := scanVenue(rows)
		if err != nil {
			return nil, err
		}
		venues = append(venues, venue)
	}
	return venues, rows.Err()
}

func (r *TimescaleRepository) CountActiveSessionsForPortfolio(ctx context.Context, userID, portfolioID int64) (int64, error) {
	var count int64
	err := r.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM strategy_sessions
		WHERE user_id = $1 AND portfolio_id = $2 AND status IN (3, 4)`, userID, portfolioID).Scan(&count)
	return count, err
}

func (r *TimescaleRepository) SaveSessionVenues(ctx context.Context, sessionID string, venues []domain.Venue) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if err := saveSessionVenuesTx(ctx, tx, sessionID, venues); err != nil {
		return err
	}
	return tx.Commit()
}

func listActivePortfolioVenuesTx(ctx context.Context, tx *sql.Tx, portfolioID int64) ([]domain.Venue, error) {
	rows, err := tx.QueryContext(ctx, venueSelectSQL+` WHERE portfolio_id = $1 AND status = $2 ORDER BY exchange, market`,
		portfolioID, int16(domain.VenueStatusActive))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	venues := make([]domain.Venue, 0)
	for rows.Next() {
		venue, err := scanVenue(rows)
		if err != nil {
			return nil, err
		}
		venues = append(venues, venue)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return venues, nil
}

func saveSessionVenuesTx(ctx context.Context, tx *sql.Tx, sessionID string, venues []domain.Venue) error {
	for _, venue := range venues {
		var portfolioID int64
		if venue.PortfolioID != nil {
			portfolioID = *venue.PortfolioID
		}
		if portfolioID == 0 {
			return ErrNotFound
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_venues (
				session_id, venue_id, portfolio_id, user_id, exchange, market, environment,
				display_name, api_key, credential_fingerprint, margin_mode, position_mode, venue_status
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT (session_id, venue_id) DO UPDATE SET
				display_name = EXCLUDED.display_name,
				api_key = EXCLUDED.api_key,
				credential_fingerprint = EXCLUDED.credential_fingerprint,
				margin_mode = EXCLUDED.margin_mode,
				position_mode = EXCLUDED.position_mode,
				venue_status = EXCLUDED.venue_status,
				captured_at = NOW()`,
			sessionID, venue.VenueID, portfolioID, venue.UserID, int16(venue.Exchange), int16(venue.Market), int16(venue.Environment),
			venue.DisplayName, venue.APIKey, venue.CredentialFingerprint, int16(venue.MarginMode), int16(venue.PositionMode), int16(venue.Status)); err != nil {
			return err
		}
	}
	return nil
}

func (r *TimescaleRepository) ResolveVenueRouteMeta(ctx context.Context, portfolioID int64, exchange domain.Exchange, market domain.Market) (domain.VenueRouteMeta, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT a.portfolio_id, v.venue_id, a.user_id, a.environment, v.exchange, v.market,
		       v.margin_mode, v.position_mode, v.api_key, v.credential_info,
		       v.credential_fingerprint, a.default_fee_rate, a.slippage_bps
		FROM portfolios a
		JOIN venues v ON v.portfolio_id = a.portfolio_id
		WHERE a.portfolio_id = $1
		  AND a.status = $2
		  AND v.status = $3
		  AND v.exchange = $4
		  AND v.market = $5
		LIMIT 1`, portfolioID, int16(domain.PortfolioStatusActive), int16(domain.VenueStatusActive), int16(exchange), int16(market))
	var meta domain.VenueRouteMeta
	var env, ex, mk, marginMode, positionMode int16
	if err := row.Scan(
		&meta.PortfolioID, &meta.VenueID, &meta.UserID, &env, &ex, &mk,
		&marginMode, &positionMode, &meta.APIKey, &meta.CredentialInfo,
		&meta.CredentialFingerprint, &meta.DefaultFeeRate, &meta.SlippageBps,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.VenueRouteMeta{}, ErrNotFound
		}
		return domain.VenueRouteMeta{}, err
	}
	meta.Environment = domain.Environment(env)
	meta.Exchange = domain.Exchange(ex)
	meta.Market = domain.Market(mk)
	meta.MarginMode = domain.MarginMode(marginMode)
	meta.PositionMode = domain.PositionMode(positionMode)
	return meta, nil
}

// ResolveVenueRouteMetaByVenue resolves the exact Venue captured by a
// persisted order. It intentionally does not substitute the Portfolio's
// current active Venue. An inactive or released Venue remains resolvable for
// outstanding-order recovery as long as it still belongs to the same user and
// all immutable route facts match.
func (r *TimescaleRepository) ResolveVenueRouteMetaByVenue(ctx context.Context, portfolioID, venueID int64, exchange domain.Exchange, environment domain.Environment, market domain.Market) (domain.VenueRouteMeta, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT a.portfolio_id, v.venue_id, a.user_id, v.environment, v.exchange, v.market,
		       v.margin_mode, v.position_mode, v.api_key, v.credential_info,
		       v.credential_fingerprint, a.default_fee_rate, a.slippage_bps
		FROM portfolios a
		JOIN venues v ON v.user_id = a.user_id
		WHERE a.portfolio_id = $1
		  AND a.status = $2
		  AND v.venue_id = $3
		  AND v.exchange = $4
		  AND v.environment = $5
		  AND v.market = $6
		LIMIT 1`, portfolioID, int16(domain.PortfolioStatusActive), venueID, int16(exchange), int16(environment), int16(market))
	var meta domain.VenueRouteMeta
	var env, ex, mk, marginMode, positionMode int16
	if err := row.Scan(
		&meta.PortfolioID, &meta.VenueID, &meta.UserID, &env, &ex, &mk,
		&marginMode, &positionMode, &meta.APIKey, &meta.CredentialInfo,
		&meta.CredentialFingerprint, &meta.DefaultFeeRate, &meta.SlippageBps,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.VenueRouteMeta{}, ErrNotFound
		}
		return domain.VenueRouteMeta{}, err
	}
	meta.Environment = domain.Environment(env)
	meta.Exchange = domain.Exchange(ex)
	meta.Market = domain.Market(mk)
	meta.MarginMode = domain.MarginMode(marginMode)
	meta.PositionMode = domain.PositionMode(positionMode)
	return meta, nil
}

const venueSelectSQL = `
	SELECT venue_id, user_id, portfolio_id, exchange, market, environment, status,
	       display_name, description, api_key, credential_info, credential_key_version,
	       credential_fingerprint, margin_mode, position_mode, created_at, updated_at,
	       last_used_at, archived_at, archived_reason
	FROM venues`

func lockPortfolioEnvironment(ctx context.Context, tx *sql.Tx, userID, portfolioID int64) (domain.Environment, error) {
	var env int16
	if err := tx.QueryRowContext(ctx, `
		SELECT environment
		FROM portfolios
		WHERE portfolio_id = $1 AND user_id = $2 AND status = $3
		FOR UPDATE`, portfolioID, userID, int16(domain.PortfolioStatusActive)).Scan(&env); err != nil {
		if err == sql.ErrNoRows {
			return 0, ErrNotFound
		}
		return 0, err
	}
	return domain.Environment(env), nil
}

func ensureNoActivePortfolioSessions(ctx context.Context, tx *sql.Tx, userID, portfolioID int64) error {
	var count int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM strategy_sessions
		WHERE user_id = $1 AND portfolio_id = $2 AND status IN (3, 4)`, userID, portfolioID).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return ErrConflict
	}
	return nil
}

func insertVenueEvent(ctx context.Context, tx *sql.Tx, venueID int64, portfolioID *int64, userID int64, eventType int16, reason string) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO venue_events (venue_id, portfolio_id, user_id, event_type, reason, detail_json)
		VALUES ($1, $2, $3, $4, $5, '{}'::jsonb)`,
		venueID, portfolioID, userID, eventType, reason)
	return err
}

func scanVenue(s interface{ Scan(...any) error }) (domain.Venue, error) {
	var venue domain.Venue
	var portfolioID sql.NullInt64
	var exchange, market, env, status, marginMode, positionMode int16
	var lastUsedAt, archivedAt sql.NullTime
	if err := s.Scan(
		&venue.VenueID, &venue.UserID, &portfolioID, &exchange, &market, &env, &status,
		&venue.DisplayName, &venue.Description, &venue.APIKey, &venue.CredentialInfo, &venue.CredentialKeyVersion,
		&venue.CredentialFingerprint, &marginMode, &positionMode, &venue.CreatedAt, &venue.UpdatedAt,
		&lastUsedAt, &archivedAt, &venue.ArchivedReason,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.Venue{}, ErrNotFound
		}
		return domain.Venue{}, err
	}
	if portfolioID.Valid {
		v := portfolioID.Int64
		venue.PortfolioID = &v
	}
	venue.Exchange = domain.Exchange(exchange)
	venue.Market = domain.Market(market)
	venue.Environment = domain.Environment(env)
	venue.Status = domain.VenueStatus(status)
	venue.MarginMode = domain.MarginMode(marginMode)
	venue.PositionMode = domain.PositionMode(positionMode)
	venue.LastUsedAt = nullTimePtr(lastUsedAt)
	venue.ArchivedAt = nullTimePtr(archivedAt)
	return venue, nil
}

// --- Current state management ---

// UpdatePortfolioState writes the current wallet state into the portfolios table (O(1) PK update).
func (r *TimescaleRepository) UpdatePortfolioState(ctx context.Context, info domain.OnlinePortfolioInfo) error {
	checkpoints, err := domain.MergeFuturesOrderCheckpoints(nil, info.Futures.OrderCheckpoints)
	if err != nil {
		return fmt.Errorf("validate Portfolio order checkpoints: %w", err)
	}
	info.Futures.OrderCheckpoints = checkpoints
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin Portfolio state update: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, info.PortfolioID); err != nil {
		return fmt.Errorf("lock Portfolio state: %w", err)
	}
	var existingRaw []byte
	err = tx.QueryRowContext(ctx, `SELECT snapshot_json FROM portfolios WHERE portfolio_id=$1 FOR UPDATE`, info.PortfolioID).Scan(&existingRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read existing Portfolio state: %w", err)
	}
	if len(existingRaw) > 0 {
		existing, err := unmarshalPortfolioSnapshotJSON(existingRaw, "existing Portfolio state")
		if err != nil {
			return err
		}
		merged, err := domain.MergeFuturesOrderCheckpoints(
			existing.Futures.OrderCheckpoints,
			info.Futures.OrderCheckpoints,
		)
		if err != nil {
			return fmt.Errorf("merge Portfolio order checkpoints: %w", err)
		}
		info.Futures.OrderCheckpoints = merged
		if existing.Futures.LastAppliedIncomeEntryID > info.Futures.LastAppliedIncomeEntryID {
			info.Futures.LastAppliedIncomeEntryID = existing.Futures.LastAppliedIncomeEntryID
		}
	}
	snapshotJSON, err := marshalPortfolioSnapshotJSON(portfolioSnapshotJSON{Futures: info.Futures, Spot: info.Spot})
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, `
		UPDATE portfolios
		SET snapshot_json     = $1,
		    total_value       = $2,
		    wallet_balance    = $3,
		    available_balance = $4,
		    state_updated_at  = $5,
		    updated_at        = $5
		WHERE portfolio_id = $6`,
		snapshotJSON,
		info.TotalValue, info.WalletBalance, info.AvailableBalance,
		now, info.PortfolioID)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit Portfolio state update: %w", err)
	}
	return nil
}

// GetPortfolioState reads the current wallet state from the portfolios table (O(1) PK lookup).
func (r *TimescaleRepository) GetPortfolioState(ctx context.Context, portfolioID int64) (domain.OnlinePortfolioInfo, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT portfolio_id, environment, snapshot_json,
		       total_value, wallet_balance, available_balance, state_updated_at
		FROM portfolios WHERE portfolio_id = $1`,
		portfolioID)

	var info domain.OnlinePortfolioInfo
	var env int16
	var snapshotRaw []byte
	var stateUpdatedAt sql.NullTime
	if err := row.Scan(
		&info.PortfolioID, &env,
		&snapshotRaw,
		&info.TotalValue, &info.WalletBalance, &info.AvailableBalance,
		&stateUpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.OnlinePortfolioInfo{}, ErrNotFound
		}
		return domain.OnlinePortfolioInfo{}, err
	}
	info.Environment = domain.Environment(env)
	if stateUpdatedAt.Valid {
		info.UpdatedAt = stateUpdatedAt.Time
	}
	if len(snapshotRaw) > 0 {
		snapshot, err := unmarshalPortfolioSnapshotJSON(snapshotRaw, "portfolio snapshot")
		if err != nil {
			return domain.OnlinePortfolioInfo{}, err
		}
		info.Futures = snapshot.Futures
		info.Spot = snapshot.Spot
	}
	return info, nil
}

// UpsertVenueWalletState writes the current wallet state for a bound venue.
func (r *TimescaleRepository) UpsertVenueWalletState(ctx context.Context, venue domain.Venue, info domain.OnlinePortfolioInfo) error {
	if venue.Market == domain.MarketPerpetualFutures || venue.Market == domain.MarketDeliveryFutures {
		info.Futures.Positions = append([]domain.FuturesPosition(nil), info.Futures.Positions...)
		for index := range info.Futures.Positions {
			info.Futures.Positions[index].VenueID = venue.VenueID
		}
		merged, err := domain.MergeFuturesOrderCheckpoints(nil, info.Futures.OrderCheckpoints)
		if err != nil {
			return fmt.Errorf("validate venue order checkpoints: %w", err)
		}
		info.Futures.OrderCheckpoints = merged
	}
	updatedAt := info.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	var portfolioID any
	if venue.PortfolioID != nil {
		portfolioID = *venue.PortfolioID
		if info.PortfolioID == 0 {
			info.PortfolioID = *venue.PortfolioID
		}
	}
	info.Environment = venue.Environment
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin venue wallet state upsert: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, venue.VenueID); err != nil {
		return fmt.Errorf("lock venue wallet state: %w", err)
	}
	if venue.Market == domain.MarketPerpetualFutures || venue.Market == domain.MarketDeliveryFutures {
		var existingRaw []byte
		err := tx.QueryRowContext(ctx, `SELECT snapshot_json FROM venue_wallet_states WHERE venue_id=$1 FOR UPDATE`, venue.VenueID).Scan(&existingRaw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read existing venue wallet state: %w", err)
		}
		if err == nil && len(existingRaw) > 0 {
			existing, err := unmarshalPortfolioSnapshotJSON(existingRaw, "existing venue wallet state")
			if err != nil {
				return err
			}
			merged, err := domain.MergeFuturesOrderCheckpoints(
				existing.Futures.OrderCheckpoints,
				info.Futures.OrderCheckpoints,
			)
			if err != nil {
				return fmt.Errorf("merge venue order checkpoints: %w", err)
			}
			info.Futures.OrderCheckpoints = merged
			if existing.Futures.LastAppliedIncomeEntryID > info.Futures.LastAppliedIncomeEntryID {
				info.Futures.LastAppliedIncomeEntryID = existing.Futures.LastAppliedIncomeEntryID
			}
		}
	}
	snapshotJSON, err := marshalPortfolioSnapshotJSON(portfolioSnapshotJSON{Futures: info.Futures, Spot: info.Spot})
	if err != nil {
		return fmt.Errorf("marshal venue wallet state: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO venue_wallet_states (
			venue_id, portfolio_id, user_id, exchange, environment, market,
			total_value, wallet_balance, available_balance, snapshot_json, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (venue_id) DO UPDATE SET
			portfolio_id = EXCLUDED.portfolio_id,
			user_id = EXCLUDED.user_id,
			exchange = EXCLUDED.exchange,
			environment = EXCLUDED.environment,
			market = EXCLUDED.market,
			total_value = EXCLUDED.total_value,
			wallet_balance = EXCLUDED.wallet_balance,
			available_balance = EXCLUDED.available_balance,
			snapshot_json = EXCLUDED.snapshot_json,
			updated_at = EXCLUDED.updated_at`,
		venue.VenueID, portfolioID, venue.UserID, int16(venue.Exchange), int16(venue.Environment), int16(venue.Market),
		info.TotalValue, info.WalletBalance, info.AvailableBalance, snapshotJSON, updatedAt)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit venue wallet state upsert: %w", err)
	}
	return nil
}

// GetVenueWalletState reads the current wallet state for one venue.
func (r *TimescaleRepository) GetVenueWalletState(ctx context.Context, venueID, userID int64) (domain.OnlinePortfolioInfo, error) {
	query := `
		SELECT portfolio_id, environment, snapshot_json,
		       total_value, wallet_balance, available_balance, updated_at
		FROM venue_wallet_states
		WHERE venue_id = $1`
	args := []any{venueID}
	if userID > 0 {
		query += " AND user_id = $2"
		args = append(args, userID)
	}
	row := r.db.QueryRowContext(ctx, query, args...)

	var info domain.OnlinePortfolioInfo
	var portfolioID sql.NullInt64
	var env int16
	var snapshotRaw []byte
	if err := row.Scan(
		&portfolioID, &env,
		&snapshotRaw,
		&info.TotalValue, &info.WalletBalance, &info.AvailableBalance,
		&info.UpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.OnlinePortfolioInfo{}, ErrNotFound
		}
		return domain.OnlinePortfolioInfo{}, err
	}
	if portfolioID.Valid {
		info.PortfolioID = portfolioID.Int64
	}
	info.Environment = domain.Environment(env)
	if len(snapshotRaw) > 0 {
		snapshot, err := unmarshalPortfolioSnapshotJSON(snapshotRaw, "venue wallet state")
		if err != nil {
			return domain.OnlinePortfolioInfo{}, err
		}
		info.Futures = snapshot.Futures
		info.Spot = snapshot.Spot
	}
	return info, nil
}

// --- Snapshot (archive) management ---

// --- Strategy management ---

func (r *TimescaleRepository) CreateStrategy(ctx context.Context, s domain.Strategy) (int64, error) {
	var id int64
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO strategies (
			user_id, name, version, description, code, archived, created_at,
			runtime_version, runtime_profile
		)
		VALUES ($1, $2, $3, $4, $5, false, NOW(), $6, $7)
		RETURNING strategy_id`,
		s.UserID, s.Name, s.Version, s.Description, s.Code,
		normalizeRuntimeVersion(s.RuntimeVersion), normalizeRuntimeProfile(s.RuntimeProfile),
	).Scan(&id)
	return id, err
}

func (r *TimescaleRepository) GetStrategy(ctx context.Context, strategyID, userID int64) (domain.Strategy, error) {
	query := `
		SELECT strategy_id, user_id, name, version, description, code, archived, created_at,
		       runtime_version, runtime_profile
		FROM strategies WHERE strategy_id = $1`
	args := []any{strategyID}
	if userID > 0 {
		query += " AND user_id = $2"
		args = append(args, userID)
	}
	row := r.db.QueryRowContext(ctx, query, args...)
	return scanStrategy(row)
}

func (r *TimescaleRepository) ListStrategies(ctx context.Context, userID int64, namePrefix string, activeOnly bool) ([]domain.Strategy, error) {
	query := `SELECT strategy_id, user_id, name, version, description, '' AS code, archived, created_at, runtime_version, runtime_profile FROM strategies WHERE 1=1`
	args := []any{}
	if userID > 0 {
		args = append(args, userID)
		query += fmt.Sprintf(" AND user_id = $%d", len(args))
	}
	if namePrefix != "" {
		args = append(args, namePrefix+"%")
		query += fmt.Sprintf(" AND name LIKE $%d", len(args))
	}
	if activeOnly {
		query += " AND archived = false"
	}
	query += " ORDER BY created_at DESC, strategy_id DESC"

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []domain.Strategy
	for rows.Next() {
		s, err := scanStrategy(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, s)
	}
	return result, rows.Err()
}

func (r *TimescaleRepository) ListStrategiesPage(ctx context.Context, userID int64, namePrefix string, activeOnly bool, limit, offset int) ([]domain.Strategy, PageMeta, error) {
	limit, offset = normalizePage(limit, offset)
	where := " WHERE 1=1"
	args := []any{}
	if userID > 0 {
		args = append(args, userID)
		where += fmt.Sprintf(" AND user_id = $%d", len(args))
	}
	if namePrefix != "" {
		args = append(args, namePrefix+"%")
		where += fmt.Sprintf(" AND name LIKE $%d", len(args))
	}
	if activeOnly {
		where += " AND archived = false"
	}

	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM strategies"+where, args...).Scan(&total); err != nil {
		return nil, PageMeta{}, err
	}

	listArgs := append([]any{}, args...)
	listArgs = append(listArgs, limit+1, offset)
	query := `SELECT strategy_id, user_id, name, version, description, '' AS code, archived, created_at, runtime_version, runtime_profile FROM strategies` +
		where + fmt.Sprintf(" ORDER BY created_at DESC, strategy_id DESC LIMIT $%d OFFSET $%d", len(listArgs)-1, len(listArgs))
	rows, err := r.db.QueryContext(ctx, query, listArgs...)
	if err != nil {
		return nil, PageMeta{}, err
	}
	defer rows.Close()

	var result []domain.Strategy
	for rows.Next() {
		s, err := scanStrategy(rows)
		if err != nil {
			return nil, PageMeta{}, err
		}
		result = append(result, s)
	}
	if err := rows.Err(); err != nil {
		return nil, PageMeta{}, err
	}
	hasMore := len(result) > limit
	if hasMore {
		result = result[:limit]
	}
	return result, PageMeta{Total: total, HasMore: hasMore}, nil
}

func (r *TimescaleRepository) ArchiveStrategy(ctx context.Context, strategyID int64) error {
	res, err := r.sqlExec.ExecContext(ctx,
		`UPDATE strategies SET archived = true WHERE strategy_id = $1`, strategyID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func scanStrategy(s interface{ Scan(...any) error }) (domain.Strategy, error) {
	var st domain.Strategy
	if err := s.Scan(&st.StrategyID, &st.UserID, &st.Name, &st.Version, &st.Description, &st.Code, &st.Archived, &st.CreatedAt, &st.RuntimeVersion, &st.RuntimeProfile); err != nil {
		if err == sql.ErrNoRows {
			return domain.Strategy{}, ErrNotFound
		}
		return domain.Strategy{}, err
	}
	st.RuntimeVersion = normalizeRuntimeVersion(st.RuntimeVersion)
	st.RuntimeProfile = normalizeRuntimeProfile(st.RuntimeProfile)
	return st, nil
}

func normalizeRuntimeVersion(version string) string {
	version = strings.TrimSpace(version)
	if version == "" {
		return "1.0.0"
	}
	return version
}

func normalizeRuntimeProfile(profile string) string {
	profile = strings.TrimSpace(profile)
	if profile == "" {
		return "platform-python-3.13"
	}
	return profile
}

func normalizeSessionType(env domain.Environment, sessionType string) string {
	sessionType = strings.TrimSpace(sessionType)
	if sessionType != "" {
		return sessionType
	}
	if env == domain.EnvironmentDemo {
		return "demo"
	}
	return "backtest"
}

func sessionStatusCode(status string) int16 {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "queued", "created", "pending":
		return 1
	case "preflight":
		return 2
	case "running", "":
		return 3
	case "stopping":
		return 4
	case "recoverable":
		return 5
	case "finished":
		return 6
	case "stopped":
		return 7
	case "failed":
		return 8
	case domain.SessionStatusPreflightFailed:
		return 9
	case domain.SessionStatusStopFailed:
		return 10
	default:
		return 8
	}
}

func sessionStatusText(status int16) string {
	switch status {
	case 1:
		return "pending"
	case 2:
		return "preflight"
	case 3:
		return "running"
	case 4:
		return "stopping"
	case 5:
		return "recoverable"
	case 6:
		return "finished"
	case 7:
		return "stopped"
	case 8:
		return "failed"
	case 9:
		return domain.SessionStatusPreflightFailed
	case 10:
		return domain.SessionStatusStopFailed
	default:
		return "failed"
	}
}

// --- Strategy session management ---

const sessionSelectColumns = `
	session_id, portfolio_id, user_id, strategy_id, environment, status, interval,
	start_time_ms, end_time_ms, bars_processed, error, error_code, error_message, error_detail_json,
	runtime_id, runtime_source, runtime_name, session_type, runtime_version, session_name,
	indicator_finalization_pending, started_at, completed_at, created_at,
	COALESCE((
		SELECT operation_id
		FROM strategy_launch_operations
		WHERE session_id = strategy_sessions.session_id AND state = 'committed'
		ORDER BY created_at DESC
		LIMIT 1
	), '') AS launch_operation_id`

func (r *TimescaleRepository) BeginStrategyLaunch(
	ctx context.Context,
	operation domain.StrategyLaunchOperation,
	intents []domain.TargetAdmission,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	operationID := strings.TrimSpace(operation.OperationID)
	sessionID := strings.TrimSpace(operation.SessionID)
	runtimeID := strings.TrimSpace(operation.RuntimeID)
	detailJSON := strings.TrimSpace(operation.PrimaryErrorDetailJSON)
	if detailJSON == "" {
		detailJSON = "{}"
	}
	createdAt := operation.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	var strategyID any
	if operation.StrategyID > 0 {
		strategyID = operation.StrategyID
	}
	var lockedPortfolioID int64
	if err := tx.QueryRowContext(ctx, `
		SELECT portfolio_id
		FROM portfolios
		WHERE portfolio_id = $1
		  AND user_id = $2
		  AND environment = $3
		FOR UPDATE`,
		operation.PortfolioID, operation.UserID, int16(operation.Environment),
	).Scan(&lockedPortfolioID); err != nil {
		if err == sql.ErrNoRows {
			return ErrNotFound
		}
		return err
	}
	var portfolioBusy bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM strategy_launch_operations
			WHERE user_id = $1
			  AND portfolio_id = $2
			  AND state IN ('applying', 'recovery_required')
			UNION ALL
			SELECT 1
			FROM strategy_sessions
			WHERE user_id = $1
			  AND portfolio_id = $2
			  AND status IN (1, 2, 3, 4)
		)`, operation.UserID, lockedPortfolioID).Scan(&portfolioBusy); err != nil {
		return err
	}
	if portfolioBusy {
		return ErrConflict
	}
	if err := supersedeResumedStrategySessionTx(ctx, tx, operation); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO strategy_launch_operations (
			operation_id, user_id, portfolio_id, strategy_id, session_id,
			environment, runtime_id, state, primary_error_code,
			primary_error_message, primary_error_detail_json, created_at, updated_at
		)
		SELECT $1, p.user_id, p.portfolio_id, $4, $5,
		       p.environment, $7, $8, $9, $10, $11::jsonb, $12, $12
		FROM portfolios p
		WHERE p.portfolio_id = $3
		  AND p.user_id = $2
		  AND p.environment = $6`,
		operationID, operation.UserID, operation.PortfolioID, strategyID, sessionID,
		int16(operation.Environment), runtimeID, domain.StrategyLaunchStateApplying,
		strings.TrimSpace(operation.PrimaryErrorCode),
		strings.TrimSpace(operation.PrimaryErrorMessage), detailJSON, createdAt.UTC())
	if err != nil {
		if isUniqueViolation(err) {
			return ErrConflict
		}
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}

	for _, intent := range intents {
		symbol := strings.ToUpper(strings.TrimSpace(intent.Symbol))
		fingerprint := strings.TrimSpace(intent.CredentialFingerprint)
		acquiredAt := intent.AcquiredAt
		if acquiredAt.IsZero() {
			acquiredAt = createdAt
		}
		leaseExpiresAt := acquiredAt.Add(strategyLaunchAdmissionLease)
		if intent.LeaseExpiresAt != nil {
			leaseExpiresAt = intent.LeaseExpiresAt.UTC()
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO strategy_target_admissions (
				operation_id, exchange, environment, credential_fingerprint,
				market, symbol, venue_id, state, lease_expires_at,
				acquired_at, updated_at
			)
			SELECT $1, v.exchange, v.environment, v.credential_fingerprint,
			       v.market, $6, v.venue_id, 'active', $8, $9, $9
			FROM venues v
			WHERE v.venue_id = $7
			  AND v.user_id = $11
			  AND v.portfolio_id = $10
			  AND v.status = $12
			  AND v.exchange = $2
			  AND v.environment = $3
			  AND v.credential_fingerprint = $4
			  AND v.market = $5`,
			operationID, int16(intent.Exchange), int16(intent.Environment), fingerprint,
			int16(intent.Market), symbol, intent.VenueID, leaseExpiresAt, acquiredAt.UTC(),
			operation.PortfolioID, operation.UserID, int16(domain.VenueStatusActive))
		if err != nil {
			if isUniqueViolation(err) {
				return ErrConflict
			}
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
	}
	return tx.Commit()
}

func supersedeResumedStrategySessionTx(
	ctx context.Context,
	tx *sql.Tx,
	operation domain.StrategyLaunchOperation,
) error {
	resumeSessionID := strings.TrimSpace(operation.ResumeSessionID)
	if resumeSessionID == "" {
		return nil
	}
	newSessionID := strings.TrimSpace(operation.SessionID)
	if newSessionID == "" || resumeSessionID == newSessionID {
		return ErrConflict
	}

	var status int16
	var strategyID int64
	var environment int16
	if err := tx.QueryRowContext(ctx, `
		SELECT status, COALESCE(strategy_id, 0), environment
		FROM strategy_sessions
		WHERE session_id = $1
		  AND user_id = $2
		  AND portfolio_id = $3
		FOR UPDATE`,
		resumeSessionID,
		operation.UserID,
		operation.PortfolioID,
	).Scan(&status, &strategyID, &environment); err != nil {
		if err == sql.ErrNoRows {
			return ErrConflict
		}
		return err
	}
	if strategyID != operation.StrategyID ||
		environment != int16(operation.Environment) ||
		(status != sessionStatusCode("recoverable") && status != sessionStatusCode("stopped")) {
		return ErrConflict
	}
	if status == sessionStatusCode("stopped") {
		return nil
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE strategy_sessions
		SET status = $2,
		    error_code = 'SESSION_SUPERSEDED_BY_RESUME',
		    error_message = format('Session superseded by Resume request for %s', $3::text),
		    error_detail_json = jsonb_build_object(
		        'resumed_as_session_id', $3::text,
		        'resume_launch_operation_id', $4::text
		    ),
		    completed_at = COALESCE(completed_at, NOW())
		WHERE session_id = $1
		  AND status = $5`,
		resumeSessionID,
		sessionStatusCode("stopped"),
		newSessionID,
		strings.TrimSpace(operation.OperationID),
		sessionStatusCode("recoverable"),
	)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected != 1 {
		return ErrConflict
	}
	return releaseSessionTargetAdmissionsTx(ctx, tx, resumeSessionID)
}

// RecoverExpiredStrategyLaunches resolves abandoned pre-Session launch
// journals. A journal that proves no rollback obligation is released. Any
// ambiguous exchange mutation is quarantined as recovery_required and emits a
// durable operator notification; it is never released merely because its
// lease expired.
func (r *TimescaleRepository) RecoverExpiredStrategyLaunches(
	ctx context.Context,
	now time.Time,
	limit int,
) (int, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	now = now.UTC()
	staleBefore := now.Add(-strategyLaunchAdmissionLease)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck

	type expiredLaunch struct {
		operationID string
		userID      int64
		portfolioID int64
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT operation.operation_id, operation.user_id, operation.portfolio_id
		FROM strategy_launch_operations operation
		WHERE operation.state = 'applying'
		  AND NOT EXISTS (
			SELECT 1
			FROM strategy_sessions session
			WHERE session.session_id = operation.session_id
		  )
		  AND (
			operation.updated_at <= $1
			OR EXISTS (
				SELECT 1
				FROM strategy_target_admissions admission
				WHERE admission.operation_id = operation.operation_id
				  AND admission.state = 'active'
				  AND admission.session_id IS NULL
				  AND admission.lease_expires_at <= $2
			)
		  )
		ORDER BY operation.created_at, operation.operation_id
		FOR UPDATE OF operation SKIP LOCKED
		LIMIT $3`, staleBefore, now, limit)
	if err != nil {
		return 0, err
	}
	expired := make([]expiredLaunch, 0, limit)
	for rows.Next() {
		var launch expiredLaunch
		if err := rows.Scan(&launch.operationID, &launch.userID, &launch.portfolioID); err != nil {
			rows.Close()
			return 0, err
		}
		expired = append(expired, launch)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, launch := range expired {
		var rollbackAmbiguous bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM strategy_leverage_apply_attempts
				WHERE operation_id = $1
				  AND rollback_status NOT IN ($2, $3)
			)`, launch.operationID, domain.LeverageRollbackStatusNotRequired,
			domain.LeverageRollbackStatusRolledBack,
		).Scan(&rollbackAmbiguous); err != nil {
			return 0, err
		}

		result := domain.StrategyLaunchOperation{
			OperationID:            launch.operationID,
			State:                  domain.StrategyLaunchStateFailed,
			PrimaryErrorCode:       "STRATEGY_LAUNCH_LEASE_EXPIRED",
			PrimaryErrorMessage:    "strategy launch expired before Session commit",
			PrimaryErrorDetailJSON: `{"recovered_from":"applying"}`,
		}
		if rollbackAmbiguous {
			result.State = domain.StrategyLaunchStateRecoveryRequired
			result.PrimaryErrorCode = "LEVERAGE_ROLLBACK_RECOVERY_REQUIRED"
			result.PrimaryErrorMessage = "expired strategy launch has an ambiguous Futures leverage mutation"
		}
		userID, portfolioID, err := failStrategyLaunchTx(
			ctx,
			tx,
			launch.operationID,
			result,
			!rollbackAmbiguous,
		)
		if err != nil {
			return 0, err
		}
		if userID != launch.userID || portfolioID != launch.portfolioID {
			return 0, ErrConflict
		}
		if !rollbackAmbiguous {
			continue
		}

		var symbols []string
		if err := tx.QueryRowContext(ctx, `
			SELECT ARRAY(
				SELECT DISTINCT attempt.symbol
				FROM strategy_leverage_apply_attempts attempt
				JOIN strategy_target_admissions admission
				  ON admission.operation_id = attempt.operation_id
				 AND admission.venue_id = attempt.venue_id
				 AND admission.exchange = attempt.exchange
				 AND admission.environment = attempt.environment
				 AND admission.market = attempt.market
				 AND admission.symbol = attempt.symbol
				WHERE attempt.operation_id = $1
				  AND attempt.rollback_status NOT IN ($2, $3)
				ORDER BY attempt.symbol
			)`, launch.operationID, domain.LeverageRollbackStatusNotRequired,
			domain.LeverageRollbackStatusRolledBack,
		).Scan(pq.Array(&symbols)); err != nil {
			return 0, err
		}
		if len(symbols) == 0 {
			return 0, ErrConflict
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO strategy_leverage_notification_outbox (
				dedupe_key, operation_id, user_id, portfolio_id, event_type,
				affected_symbols, status, next_attempt_at, created_at, updated_at
			) VALUES (
				$1, $1, $2, $3, 'strategy.leverage_rollback_failed',
				$4, 'pending', $5, $5, $5
			)
			ON CONFLICT (dedupe_key) DO NOTHING`,
			launch.operationID, launch.userID, launch.portfolioID,
			pq.Array(symbols), now,
		); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(expired), nil
}

func (r *TimescaleRepository) RecordLeverageAttempt(
	ctx context.Context,
	attempt domain.LeverageApplyAttempt,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	operationID := strings.TrimSpace(attempt.OperationID)
	var operationState string
	if err := tx.QueryRowContext(ctx, `
		SELECT state
		FROM strategy_launch_operations
		WHERE operation_id = $1
		FOR UPDATE`, operationID).Scan(&operationState); err != nil {
		if err == sql.ErrNoRows {
			return ErrNotFound
		}
		return err
	}
	if operationState != domain.StrategyLaunchStateApplying {
		return ErrConflict
	}
	applyStatus := strings.TrimSpace(attempt.ApplyStatus)
	if applyStatus == "" {
		applyStatus = domain.LeverageApplyStatusPending
	}
	rollbackStatus := strings.TrimSpace(attempt.RollbackStatus)
	if rollbackStatus == "" {
		rollbackStatus = domain.LeverageRollbackStatusNotRequired
	}
	symbol := strings.ToUpper(strings.TrimSpace(attempt.Symbol))
	var ordinal int
	err = tx.QueryRowContext(ctx, `
		INSERT INTO strategy_leverage_apply_attempts (
			operation_id, ordinal, venue_id, exchange, environment, market, symbol,
			previous_leverage, target_leverage, confirmed_leverage,
			apply_status, apply_error_code, apply_error_message, apply_retryable,
			rollback_status, rollback_error_code, rollback_error_message,
			rollback_retryable, created_at, updated_at
		)
		VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
			$11, $12, $13, $14, $15, $16, $17, $18, NOW(), NOW()
		)
		ON CONFLICT (operation_id, ordinal) DO UPDATE SET
			previous_leverage = COALESCE(
				EXCLUDED.previous_leverage,
				strategy_leverage_apply_attempts.previous_leverage
			),
			confirmed_leverage = COALESCE(
				EXCLUDED.confirmed_leverage,
				strategy_leverage_apply_attempts.confirmed_leverage
			),
			apply_status = EXCLUDED.apply_status,
			apply_error_code = EXCLUDED.apply_error_code,
			apply_error_message = EXCLUDED.apply_error_message,
			apply_retryable = EXCLUDED.apply_retryable,
			rollback_status = EXCLUDED.rollback_status,
			rollback_error_code = EXCLUDED.rollback_error_code,
			rollback_error_message = EXCLUDED.rollback_error_message,
			rollback_retryable = EXCLUDED.rollback_retryable,
			updated_at = NOW()
		WHERE strategy_leverage_apply_attempts.venue_id = EXCLUDED.venue_id
		  AND strategy_leverage_apply_attempts.exchange = EXCLUDED.exchange
		  AND strategy_leverage_apply_attempts.environment = EXCLUDED.environment
		  AND strategy_leverage_apply_attempts.market = EXCLUDED.market
		  AND strategy_leverage_apply_attempts.symbol = EXCLUDED.symbol
		  AND strategy_leverage_apply_attempts.target_leverage = EXCLUDED.target_leverage
		RETURNING ordinal`,
		operationID, attempt.Ordinal, attempt.VenueID, int16(attempt.Exchange),
		int16(attempt.Environment), int16(attempt.Market), symbol,
		attempt.PreviousLeverage, attempt.TargetLeverage, attempt.ConfirmedLeverage,
		applyStatus, strings.TrimSpace(attempt.ApplyErrorCode),
		strings.TrimSpace(attempt.ApplyErrorMessage), attempt.ApplyRetryable,
		rollbackStatus, strings.TrimSpace(attempt.RollbackErrorCode),
		strings.TrimSpace(attempt.RollbackErrorMessage), attempt.RollbackRetryable,
	).Scan(&ordinal)
	if err != nil {
		if err == sql.ErrNoRows || isUniqueViolation(err) {
			return ErrConflict
		}
		return err
	}
	return tx.Commit()
}

func (r *TimescaleRepository) CommitStrategyLaunch(
	ctx context.Context,
	operationID string,
	session domain.StrategySession,
	facts []domain.SessionTargetFact,
	spotFacts []orderrisk.StoredSpotRiskFact,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	operationID = strings.TrimSpace(operationID)
	var operationUserID, operationPortfolioID int64
	var operationStrategyID sql.NullInt64
	var operationSessionID, operationRuntimeID, operationState string
	var operationEnvironment int16
	if err := tx.QueryRowContext(ctx, `
		SELECT user_id, portfolio_id, strategy_id, session_id, environment, runtime_id, state
		FROM strategy_launch_operations
		WHERE operation_id = $1
		FOR UPDATE`, operationID).Scan(
		&operationUserID, &operationPortfolioID, &operationStrategyID,
		&operationSessionID, &operationEnvironment, &operationRuntimeID, &operationState,
	); err != nil {
		if err == sql.ErrNoRows {
			return ErrNotFound
		}
		return err
	}
	if operationState != domain.StrategyLaunchStateApplying {
		return ErrConflict
	}
	expectedSessionID := strings.TrimSpace(operationSessionID)
	if expectedSessionID == "" {
		expectedSessionID = strings.TrimSpace(session.SessionID)
	}
	if expectedSessionID == "" || strings.TrimSpace(session.SessionID) != expectedSessionID ||
		session.PortfolioID != operationPortfolioID ||
		(session.UserID > 0 && session.UserID != operationUserID) ||
		int16(session.Environment) != operationEnvironment ||
		strings.TrimSpace(session.RuntimeID) != strings.TrimSpace(operationRuntimeID) ||
		(operationStrategyID.Valid && session.StrategyID != operationStrategyID.Int64) {
		return ErrConflict
	}

	session.UserID = operationUserID
	session.PortfolioID = operationPortfolioID
	session.Environment = domain.Environment(operationEnvironment)
	if operationStrategyID.Valid {
		session.StrategyID = operationStrategyID.Int64
	}
	session.Status = "pending"
	if err := saveSessionTx(ctx, tx, session); err != nil {
		return err
	}

	var admissionCount int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM strategy_target_admissions
		WHERE operation_id = $1 AND state = 'active' AND session_id IS NULL`,
		operationID).Scan(&admissionCount); err != nil {
		return err
	}
	if operationEnvironment != int16(domain.EnvironmentBacktest) && admissionCount != len(facts) {
		return ErrConflict
	}

	for _, fact := range facts {
		if fact.SessionID != "" && strings.TrimSpace(fact.SessionID) != expectedSessionID {
			return ErrConflict
		}
		if int16(fact.Environment) != operationEnvironment {
			return ErrConflict
		}
		symbol := strings.ToUpper(strings.TrimSpace(fact.Symbol))
		confirmedAt := fact.ConfirmedAt
		if confirmedAt.IsZero() {
			confirmedAt = time.Now().UTC()
		}
		createdAt := fact.CreatedAt
		if createdAt.IsZero() {
			createdAt = confirmedAt
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO strategy_session_target_facts (
				session_id, venue_id, exchange, environment, market, symbol,
				effective_leverage, leverage_source, previous_leverage,
				confirmed_leverage, required_margin_mode, confirmed_margin_mode,
				required_position_mode, confirmed_position_mode, confirmed_at, created_at
			)
			SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16
			WHERE $4::smallint = 0::smallint OR EXISTS (
				SELECT 1
				FROM strategy_target_admissions
				WHERE operation_id = $17
				  AND venue_id = $2
				  AND exchange = $3
				  AND environment = $4
				  AND market = $5
				  AND symbol = $6
				  AND state = 'active'
				  AND session_id IS NULL
			)`,
			expectedSessionID, fact.VenueID, int16(fact.Exchange), int16(fact.Environment),
			int16(fact.Market), symbol, fact.EffectiveLeverage,
			strings.TrimSpace(fact.LeverageSource), fact.PreviousLeverage,
			fact.ConfirmedLeverage, strings.TrimSpace(fact.RequiredMarginMode),
			strings.TrimSpace(fact.ConfirmedMarginMode), strings.TrimSpace(fact.RequiredPositionMode),
			strings.TrimSpace(fact.ConfirmedPositionMode), confirmedAt.UTC(), createdAt.UTC(), operationID)
		if err != nil {
			if isUniqueViolation(err) {
				return ErrConflict
			}
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrConflict
		}
	}

	for _, record := range spotFacts {
		if strings.TrimSpace(record.SnapshotID) == "" ||
			strings.TrimSpace(record.SessionID) != expectedSessionID ||
			record.PortfolioID != operationPortfolioID || record.UserID != operationUserID ||
			record.VenueID <= 0 || record.Exchange <= 0 ||
			record.Environment != int32(operationEnvironment) ||
			record.Market != int32(domain.MarketSpot) ||
			strings.TrimSpace(record.Symbol) == "" || record.CapturedAt.IsZero() ||
			strings.TrimSpace(record.Facts.SnapshotID) != strings.TrimSpace(record.SnapshotID) {
			return ErrConflict
		}
		factsJSON, err := json.Marshal(record.Facts)
		if err != nil {
			return fmt.Errorf("encode atomic Spot risk facts: %w", err)
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO spot_session_risk_facts (
				snapshot_id, session_id, portfolio_id, venue_id, user_id,
				exchange, environment, market, symbol, captured_at, facts_json
			)
			SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb
			WHERE EXISTS (
				SELECT 1 FROM venues
				WHERE venue_id=$4 AND user_id=$5 AND portfolio_id=$3
				  AND exchange=$6 AND environment=$7 AND market=$8
			)`,
			record.SnapshotID, expectedSessionID, operationPortfolioID, record.VenueID, operationUserID,
			int16(record.Exchange), operationEnvironment, int16(record.Market),
			strings.ToUpper(strings.TrimSpace(record.Symbol)), record.CapturedAt.UTC(), string(factsJSON),
		)
		if err != nil {
			if isUniqueViolation(err) {
				return ErrConflict
			}
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrConflict
		}
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE strategy_target_admissions
		SET session_id = $2, lease_expires_at = NULL, updated_at = NOW()
		WHERE operation_id = $1
		  AND state = 'active'
		  AND session_id IS NULL`, operationID, expectedSessionID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); int(n) != admissionCount {
		return ErrConflict
	}
	res, err = tx.ExecContext(ctx, `
		UPDATE strategy_launch_operations
		SET session_id = $2, state = 'committed', updated_at = NOW(),
		    completed_at = COALESCE(completed_at, NOW())
		WHERE operation_id = $1 AND state = 'applying'`, operationID, expectedSessionID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrConflict
	}
	return tx.Commit()
}

func (r *TimescaleRepository) FailStrategyLaunch(
	ctx context.Context,
	operationID string,
	result domain.StrategyLaunchOperation,
	releaseAdmissions bool,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	if _, _, err := failStrategyLaunchTx(ctx, tx, operationID, result, releaseAdmissions); err != nil {
		return err
	}
	return tx.Commit()
}

// FailStrategyLaunchWithNotification is the crash-safe recovery boundary: the
// recovery-required launch/admission state and its uniquely keyed notification
// become durable in one database transaction. Delivery happens only later.
func (r *TimescaleRepository) FailStrategyLaunchWithNotification(
	ctx context.Context,
	operationID string,
	result domain.StrategyLaunchOperation,
	event domain.StrategyLeverageNotification,
) error {
	operationID = strings.TrimSpace(operationID)
	symbols, ok := normalizeStrategyLeverageNotification(event, operationID)
	if !ok {
		return ErrConflict
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	userID, portfolioID, err := failStrategyLaunchTx(ctx, tx, operationID, result, false)
	if err != nil {
		return err
	}
	if event.UserID != userID || event.PortfolioID != portfolioID {
		return ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO strategy_leverage_notification_outbox (
			dedupe_key, operation_id, user_id, portfolio_id, event_type,
			affected_symbols, status, next_attempt_at, created_at, updated_at
		) VALUES ($1, $1, $2, $3, $4, $5, 'pending', NOW(), NOW(), NOW())
		ON CONFLICT (dedupe_key) DO NOTHING`,
		operationID, userID, portfolioID, event.EventType, pq.Array(symbols)); err != nil {
		return err
	}
	var storedOperation, storedEvent string
	var storedUser, storedPortfolio int64
	var storedSymbols []string
	if err := tx.QueryRowContext(ctx, `
		SELECT operation_id, user_id, portfolio_id, event_type, affected_symbols
		FROM strategy_leverage_notification_outbox
		WHERE dedupe_key = $1`, operationID).Scan(
		&storedOperation, &storedUser, &storedPortfolio, &storedEvent,
		pq.Array(&storedSymbols),
	); err != nil {
		return err
	}
	if storedOperation != operationID || storedUser != userID ||
		storedPortfolio != portfolioID || storedEvent != event.EventType ||
		!slices.Equal(storedSymbols, symbols) {
		return ErrConflict
	}
	return tx.Commit()
}

func normalizeStrategyLeverageNotification(event domain.StrategyLeverageNotification, operationID string) ([]string, bool) {
	if operationID == "" || strings.TrimSpace(event.DedupeKey) != operationID ||
		strings.TrimSpace(event.OperationID) != operationID || event.UserID <= 0 ||
		event.PortfolioID <= 0 || strings.TrimSpace(event.EventType) != "strategy.leverage_rollback_failed" ||
		len(event.AffectedSymbols) == 0 {
		return nil, false
	}
	symbols := make([]string, 0, len(event.AffectedSymbols))
	last := ""
	for _, raw := range event.AffectedSymbols {
		symbol := strings.ToUpper(strings.TrimSpace(raw))
		if symbol == "" || symbol <= last {
			return nil, false
		}
		symbols = append(symbols, symbol)
		last = symbol
	}
	return symbols, true
}

func (r *TimescaleRepository) ClaimStrategyLeverageNotification(
	ctx context.Context,
	dedupeKey string,
	now time.Time,
	staleBefore time.Time,
) (domain.StrategyLeverageNotification, error) {
	claimToken := uuid.NewString()
	var record domain.StrategyLeverageNotification
	var symbols []string
	var claimedAt, deliveredAt sql.NullTime
	err := r.db.QueryRowContext(ctx, `
		UPDATE strategy_leverage_notification_outbox
		SET status = 'delivering', claim_token = $4,
		    attempt_count = attempt_count + 1,
		    claimed_at = $2, updated_at = $2
		WHERE dedupe_key = $1
		  AND (
		      (status IN ('pending', 'retry') AND next_attempt_at <= $2)
		      OR (status = 'delivering' AND claimed_at <= $3)
		  )
		RETURNING dedupe_key, operation_id, user_id, portfolio_id, event_type,
		          affected_symbols, status, claim_token, attempt_count,
		          next_attempt_at, last_error, claimed_at, delivered_at,
		          created_at, updated_at`,
		strings.TrimSpace(dedupeKey), now.UTC(), staleBefore.UTC(), claimToken,
	).Scan(
		&record.DedupeKey, &record.OperationID, &record.UserID,
		&record.PortfolioID, &record.EventType, pq.Array(&symbols),
		&record.Status, &record.ClaimToken, &record.AttemptCount,
		&record.NextAttemptAt, &record.LastError, &claimedAt, &deliveredAt,
		&record.CreatedAt, &record.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return domain.StrategyLeverageNotification{}, ErrNotFound
	}
	if err != nil {
		return domain.StrategyLeverageNotification{}, err
	}
	record.AffectedSymbols = symbols
	if claimedAt.Valid {
		value := claimedAt.Time
		record.ClaimedAt = &value
	}
	if deliveredAt.Valid {
		value := deliveredAt.Time
		record.DeliveredAt = &value
	}
	return record, nil
}

func (r *TimescaleRepository) ListStrategyLeverageNotificationsDue(
	ctx context.Context,
	now time.Time,
	staleBefore time.Time,
	limit int,
) ([]string, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT dedupe_key
		FROM strategy_leverage_notification_outbox
		WHERE (status IN ('pending', 'retry') AND next_attempt_at <= $1)
		   OR (status = 'delivering' AND claimed_at <= $2)
		ORDER BY next_attempt_at, created_at, dedupe_key
		LIMIT $3`, now.UTC(), staleBefore.UTC(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	keys := make([]string, 0, limit)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

func (r *TimescaleRepository) CompleteStrategyLeverageNotification(
	ctx context.Context,
	dedupeKey string,
	claimToken string,
	delivered bool,
	lastError string,
	nextAttemptAt time.Time,
	completedAt time.Time,
) error {
	statusValue := domain.StrategyLeverageNotificationRetry
	var deliveredAt any
	if delivered {
		statusValue = domain.StrategyLeverageNotificationDelivered
		deliveredAt = completedAt.UTC()
	}
	res, err := r.db.ExecContext(ctx, `
		UPDATE strategy_leverage_notification_outbox
		SET status = $3, claim_token = '', claimed_at = NULL,
		    last_error = $4, next_attempt_at = $5,
		    delivered_at = $6, updated_at = $7
		WHERE dedupe_key = $1 AND claim_token = $2 AND status = 'delivering'`,
		strings.TrimSpace(dedupeKey), strings.TrimSpace(claimToken), statusValue,
		strings.TrimSpace(lastError), nextAttemptAt.UTC(), deliveredAt,
		completedAt.UTC())
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected != 1 {
		return ErrConflict
	}
	return nil
}

func failStrategyLaunchTx(
	ctx context.Context,
	tx *sql.Tx,
	operationID string,
	result domain.StrategyLaunchOperation,
	releaseAdmissions bool,
) (int64, int64, error) {
	operationID = strings.TrimSpace(operationID)
	if strings.TrimSpace(result.OperationID) != "" && strings.TrimSpace(result.OperationID) != operationID {
		return 0, 0, ErrConflict
	}
	var currentState string
	var userID, portfolioID int64
	if err := tx.QueryRowContext(ctx, `
		SELECT state, user_id, portfolio_id
		FROM strategy_launch_operations
		WHERE operation_id = $1
		FOR UPDATE`, operationID).Scan(&currentState, &userID, &portfolioID); err != nil {
		if err == sql.ErrNoRows {
			return 0, 0, ErrNotFound
		}
		return 0, 0, err
	}
	if currentState == domain.StrategyLaunchStateCommitted {
		return 0, 0, ErrConflict
	}
	safeRelease := releaseAdmissions
	if releaseAdmissions {
		if err := tx.QueryRowContext(ctx, `
			SELECT NOT EXISTS (
				SELECT 1
				FROM strategy_leverage_apply_attempts
				WHERE operation_id = $1
				  AND rollback_status NOT IN ($2, $3)
			)`, operationID, domain.LeverageRollbackStatusNotRequired,
			domain.LeverageRollbackStatusRolledBack).Scan(&safeRelease); err != nil {
			return 0, 0, err
		}
	}
	nextState := domain.StrategyLaunchStateRecoveryRequired
	admissionState := domain.TargetAdmissionStateRecoveryRequired
	if safeRelease {
		nextState = domain.StrategyLaunchStateFailed
		admissionState = domain.TargetAdmissionStateReleased
	}
	forcedRecovery := releaseAdmissions && !safeRelease
	if result.State != "" && !forcedRecovery && result.State != nextState {
		return 0, 0, ErrConflict
	}
	detailJSON := strings.TrimSpace(result.PrimaryErrorDetailJSON)
	if detailJSON == "" {
		detailJSON = "{}"
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE strategy_launch_operations
		SET state = $2,
		    primary_error_code = $3,
		    primary_error_message = $4,
		    primary_error_detail_json = $5::jsonb,
		    updated_at = NOW(),
		    completed_at = COALESCE(completed_at, NOW())
		WHERE operation_id = $1`,
		operationID, nextState, strings.TrimSpace(result.PrimaryErrorCode),
		strings.TrimSpace(result.PrimaryErrorMessage), detailJSON)
	if err != nil {
		return 0, 0, err
	}
	if admissionState == domain.TargetAdmissionStateReleased {
		_, err = tx.ExecContext(ctx, `
			UPDATE strategy_target_admissions
			SET state = 'released', updated_at = NOW(),
			    released_at = COALESCE(released_at, NOW()),
			    lease_expires_at = NULL
			WHERE operation_id = $1
			  AND state IN ('active', 'recovery_required')`, operationID)
	} else {
		_, err = tx.ExecContext(ctx, `
			UPDATE strategy_target_admissions
			SET state = 'recovery_required',
			    recovery_error_code = $2,
			    recovery_error_message = $3,
			    updated_at = NOW(), released_at = NULL,
			    lease_expires_at = NULL
			WHERE operation_id = $1 AND state = 'active'`,
			operationID, strings.TrimSpace(result.PrimaryErrorCode),
			strings.TrimSpace(result.PrimaryErrorMessage))
	}
	if err != nil {
		return 0, 0, err
	}
	return userID, portfolioID, nil
}

func (r *TimescaleRepository) ListSessionTargetFacts(
	ctx context.Context,
	sessionID string,
) ([]domain.SessionTargetFact, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT session_id, venue_id, exchange, environment, market, symbol,
		       effective_leverage, leverage_source, previous_leverage,
		       confirmed_leverage, required_margin_mode, confirmed_margin_mode,
		       required_position_mode, confirmed_position_mode, confirmed_at, created_at
		FROM strategy_session_target_facts
		WHERE session_id = $1
		ORDER BY venue_id, market, symbol`, strings.TrimSpace(sessionID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []domain.SessionTargetFact
	for rows.Next() {
		var fact domain.SessionTargetFact
		var exchange, environment, market int16
		var previousLeverage sql.NullInt64
		if err := rows.Scan(
			&fact.SessionID, &fact.VenueID, &exchange, &environment, &market,
			&fact.Symbol, &fact.EffectiveLeverage, &fact.LeverageSource,
			&previousLeverage, &fact.ConfirmedLeverage, &fact.RequiredMarginMode,
			&fact.ConfirmedMarginMode, &fact.RequiredPositionMode,
			&fact.ConfirmedPositionMode, &fact.ConfirmedAt,
			&fact.CreatedAt,
		); err != nil {
			return nil, err
		}
		fact.Exchange = domain.Exchange(exchange)
		fact.Environment = domain.Environment(environment)
		fact.Market = domain.Market(market)
		if previousLeverage.Valid {
			value := int32(previousLeverage.Int64)
			fact.PreviousLeverage = &value
		}
		result = append(result, fact)
	}
	return result, rows.Err()
}

func releaseSessionTargetAdmissionsTx(ctx context.Context, tx *sql.Tx, sessionID string) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE strategy_target_admissions
		SET state = 'released', updated_at = NOW(),
		    released_at = COALESCE(released_at, NOW()),
		    lease_expires_at = NULL
		WHERE session_id = $1 AND state = 'active'`, strings.TrimSpace(sessionID))
	return err
}

func (r *TimescaleRepository) ReleaseSessionTargetAdmissions(
	ctx context.Context,
	sessionID string,
) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	sessionID = strings.TrimSpace(sessionID)
	var statusCode int16
	if err := tx.QueryRowContext(ctx, `
		SELECT status
		FROM strategy_sessions
		WHERE session_id = $1
		FOR UPDATE`, sessionID).Scan(&statusCode); err != nil {
		if err == sql.ErrNoRows {
			return ErrNotFound
		}
		return err
	}
	if !isTerminalSessionStatusCode(statusCode) {
		return ErrConflict
	}
	if err := releaseSessionTargetAdmissionsTx(ctx, tx, sessionID); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *TimescaleRepository) SaveSession(ctx context.Context, s domain.StrategySession) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if err := saveSessionTx(ctx, tx, s); err != nil {
		return err
	}
	return tx.Commit()
}

func saveSessionTx(ctx context.Context, tx *sql.Tx, s domain.StrategySession) error {
	env := s.Environment
	if env != domain.EnvironmentDemo && env != domain.EnvironmentLive {
		env = domain.EnvironmentBacktest
	}
	statusCode := sessionStatusCode(s.Status)
	var strategyID any
	if s.StrategyID != 0 {
		strategyID = s.StrategyID
	}
	var startedAt any
	if !s.StartedAt.IsZero() {
		startedAt = s.StartedAt.UTC()
	}
	var completedAt any
	if s.CompletedAt != nil {
		completedAt = s.CompletedAt.UTC()
	}
	errorDetailJSON := strings.TrimSpace(s.ErrorDetailJSON)
	if errorDetailJSON == "" {
		errorDetailJSON = "{}"
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO strategy_sessions (
			session_id, portfolio_id, user_id, strategy_id, environment, status, interval,
			start_time_ms, end_time_ms, bars_processed, error, error_code, error_message, error_detail_json,
			runtime_id, runtime_source, runtime_name, session_type, runtime_version, session_name,
			indicator_finalization_pending, started_at, completed_at
		)
		SELECT $1, a.portfolio_id, a.user_id, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13, $14, $15, $16, $17, $18, $19, $20, $21
		FROM portfolios a
		WHERE a.portfolio_id = $22
		  AND a.environment = $3`,
		s.SessionID, strategyID, int16(env), statusCode, s.Interval,
		s.StartTimeMs, s.EndTimeMs, s.BarsProcessed, s.Error,
		s.ErrorCode, s.ErrorMessage, errorDetailJSON,
		s.RuntimeID, s.RuntimeSource, s.RuntimeName,
		normalizeSessionType(env, s.SessionType), normalizeRuntimeVersion(s.RuntimeVersion), s.SessionName,
		s.IndicatorFinalizationPending, startedAt, completedAt, s.PortfolioID)
	if err != nil {
		if isUniqueViolation(err) {
			return ErrConflict
		}
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	venues, err := listActivePortfolioVenuesTx(ctx, tx, s.PortfolioID)
	if err != nil {
		return err
	}
	if err := saveSessionVenuesTx(ctx, tx, s.SessionID, venues); err != nil {
		return err
	}
	return nil
}

func (r *TimescaleRepository) UpdateSession(ctx context.Context, sessionID string, status string, barsProcessed int, errMsg string, runtimeID string) error {
	return r.UpdateSessionWithIndicatorFinalization(
		ctx,
		sessionID,
		status,
		barsProcessed,
		SessionError{Text: errMsg, DetailJSON: "{}"},
		runtimeID,
		nil,
		"",
	)
}

func (r *TimescaleRepository) UpdateSessionWithIndicatorFinalization(
	ctx context.Context,
	sessionID string,
	status string,
	barsProcessed int,
	sessionError SessionError,
	runtimeID string,
	indicatorFinalizationPending *bool,
	expectedStatus string,
) error {
	errorDetailJSON, err := NormalizeSessionErrorDetailJSON(sessionError.DetailJSON)
	if err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	statusCode := sessionStatusCode(status)
	query := `
			UPDATE strategy_sessions
			SET status = $1::smallint, bars_processed = $2, error = $3,
			    error_code = $4, error_message = $5, error_detail_json = $6::jsonb,
			    indicator_finalization_pending =
			        COALESCE($7::boolean, indicator_finalization_pending),
			    completed_at = CASE
			        WHEN $1::smallint NOT IN (1::smallint, 3::smallint, 4::smallint)
			            THEN COALESCE(completed_at, NOW())
			        ELSE completed_at
			    END
			WHERE session_id = $8
			  AND (
			    (status IN (3::smallint, 4::smallint) AND $1::smallint <> 1::smallint)
			    OR status = $1::smallint
			    OR (status = 1::smallint AND $1::smallint IN (3::smallint, 8::smallint))
			  )`
	args := []any{
		statusCode,
		barsProcessed,
		sessionError.Text,
		strings.TrimSpace(sessionError.Code),
		sessionError.Message,
		errorDetailJSON,
		indicatorFinalizationPending,
		sessionID,
	}
	if runtimeID != "" {
		args = append(args, runtimeID)
		query += " AND runtime_id = $9"
	}
	if expectedStatus != "" {
		args = append(args, sessionStatusCode(expectedStatus))
		query += fmt.Sprintf(" AND status = $%d::smallint", len(args))
	}
	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	if isTerminalSessionStatusCode(statusCode) {
		if err := releaseSessionTargetAdmissionsTx(ctx, tx, sessionID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func isTerminalSessionStatusCode(statusCode int16) bool {
	switch statusCode {
	case 6, 7, 8, 9, 10:
		return true
	default:
		return false
	}
}

func (r *TimescaleRepository) GetSession(ctx context.Context, sessionID string, userID int64) (domain.StrategySession, error) {
	query := `SELECT ` + sessionSelectColumns + ` FROM strategy_sessions WHERE session_id = $1`
	args := []any{sessionID}
	if userID > 0 {
		query += " AND user_id = $2"
		args = append(args, userID)
	}
	row := r.db.QueryRowContext(ctx, query, args...)
	session, err := scanSession(row)
	if err != nil {
		return domain.StrategySession{}, err
	}
	if err := r.attachSessionTargetFacts(ctx, &session); err != nil {
		return domain.StrategySession{}, err
	}
	return session, nil
}

func (r *TimescaleRepository) ListSessions(ctx context.Context, portfolioID, userID int64, limit, offset int) ([]domain.StrategySession, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	query := `SELECT ` + sessionSelectColumns + ` FROM strategy_sessions WHERE portfolio_id = $1`
	args := []any{portfolioID}
	if userID > 0 {
		args = append(args, userID)
		query += fmt.Sprintf(" AND user_id = $%d", len(args))
	}
	args = append(args, limit, offset)
	query += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args))
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []domain.StrategySession
	for rows.Next() {
		s, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range result {
		if err := r.attachSessionTargetFacts(ctx, &result[i]); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (r *TimescaleRepository) ListSessionsPage(ctx context.Context, filter SessionListFilter) ([]domain.StrategySession, PageMeta, error) {
	limit, offset := normalizePage(filter.Limit, filter.Offset)
	where := " WHERE 1=1"
	args := []any{}
	if filter.PortfolioID > 0 {
		args = append(args, filter.PortfolioID)
		where += fmt.Sprintf(" AND portfolio_id = $%d", len(args))
	}
	if filter.UserID > 0 {
		args = append(args, filter.UserID)
		where += fmt.Sprintf(" AND user_id = $%d", len(args))
	}
	if filter.RuntimeID != "" {
		args = append(args, filter.RuntimeID)
		where += fmt.Sprintf(" AND runtime_id = $%d", len(args))
	}
	if filter.StrategyID > 0 {
		args = append(args, filter.StrategyID)
		where += fmt.Sprintf(" AND strategy_id = $%d", len(args))
	}
	if filter.EnvironmentSet {
		args = append(args, int16(filter.Environment))
		where += fmt.Sprintf(" AND environment = $%d", len(args))
	}
	if strings.TrimSpace(filter.Status) != "" {
		args = append(args, sessionStatusCode(strings.TrimSpace(filter.Status)))
		where += fmt.Sprintf(" AND status = $%d", len(args))
	}
	if strings.TrimSpace(filter.SessionIDContains) != "" {
		args = append(args, "%"+strings.TrimSpace(filter.SessionIDContains)+"%")
		where += fmt.Sprintf(" AND session_id ILIKE $%d", len(args))
	}
	if filter.StartedAfterMs > 0 {
		args = append(args, time.UnixMilli(filter.StartedAfterMs).UTC())
		where += fmt.Sprintf(" AND started_at >= $%d", len(args))
	}
	if filter.StartedBeforeMs > 0 {
		args = append(args, time.UnixMilli(filter.StartedBeforeMs).UTC())
		where += fmt.Sprintf(" AND started_at <= $%d", len(args))
	}

	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM strategy_sessions"+where, args...).Scan(&total); err != nil {
		return nil, PageMeta{}, err
	}

	listArgs := append([]any{}, args...)
	listArgs = append(listArgs, limit+1, offset)
	query := `SELECT ` + sessionSelectColumns + ` FROM strategy_sessions` + where +
		fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(listArgs)-1, len(listArgs))
	rows, err := r.db.QueryContext(ctx, query, listArgs...)
	if err != nil {
		return nil, PageMeta{}, err
	}
	defer rows.Close()

	var result []domain.StrategySession
	for rows.Next() {
		s, err := scanSession(rows)
		if err != nil {
			return nil, PageMeta{}, err
		}
		result = append(result, s)
	}
	if err := rows.Err(); err != nil {
		return nil, PageMeta{}, err
	}
	for i := range result {
		if err := r.attachSessionTargetFacts(ctx, &result[i]); err != nil {
			return nil, PageMeta{}, err
		}
	}
	hasMore := len(result) > limit
	if hasMore {
		result = result[:limit]
	}
	return result, PageMeta{Total: total, HasMore: hasMore}, nil
}

func (r *TimescaleRepository) ListRunningSessions(ctx context.Context, runtimeID string) ([]domain.StrategySession, error) {
	query := `SELECT ` + sessionSelectColumns + ` FROM strategy_sessions WHERE status IN (3, 4)`
	args := []any{}
	if runtimeID != "" {
		args = append(args, runtimeID)
		query += " AND runtime_id = $1"
	}
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []domain.StrategySession
	for rows.Next() {
		s, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range result {
		if err := r.attachSessionTargetFacts(ctx, &result[i]); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (r *TimescaleRepository) MarkRuntimeSessionsRecoverable(ctx context.Context, runtimeID string, errMsg string) (int64, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return 0, ErrNotFound
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck

	var pendingFailed int64
	if err := tx.QueryRowContext(ctx, `
		WITH failed_pending AS (
			UPDATE strategy_sessions
			SET status = 8,
			    error = $2,
			    error_code = 'RUNTIME_DIED_BEFORE_WORKER_START',
			    error_message = $2,
			    completed_at = COALESCE(completed_at, NOW())
			WHERE runtime_id = $1
			  AND status = 1
			RETURNING session_id
		), released AS (
			UPDATE strategy_target_admissions admission
			SET state = 'released',
			    updated_at = NOW(),
			    released_at = COALESCE(released_at, NOW()),
			    lease_expires_at = NULL
			WHERE admission.session_id IN (
				SELECT session_id FROM failed_pending
			)
			  AND admission.state = 'active'
			RETURNING admission.session_id
		)
		SELECT COUNT(*) FROM failed_pending`,
		runtimeID, errMsg,
	).Scan(&pendingFailed); err != nil {
		return 0, err
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE strategy_sessions
		SET status = 5,
		    error = $2,
		    completed_at = COALESCE(completed_at, NOW())
		WHERE runtime_id = $1
		  AND status IN (3, 4)`,
		runtimeID, errMsg)
	if err != nil {
		return 0, err
	}
	recoverable, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return pendingFailed + recoverable, nil
}

func (r *TimescaleRepository) SaveStrategyIndicatorsV2(
	ctx context.Context,
	sessionID string,
	definitions []domain.StrategyIndicatorDefinitionV2,
	chunks []domain.StrategyIndicatorChunkV2,
) (int, int, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return 0, 0, fmt.Errorf("%w: indicator session_id is required", ErrConflict)
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback() //nolint:errcheck

	definitionsSaved := 0
	for _, definition := range definitions {
		payloadSessionID := strings.TrimSpace(definition.SessionID)
		if payloadSessionID != "" && payloadSessionID != sessionID {
			return 0, 0, fmt.Errorf(
				"%w: indicator definition session_id does not match request",
				ErrConflict,
			)
		}
		definition.SessionID = sessionID
		if definition.ConfigJSON == "" {
			definition.ConfigJSON = "{}"
		}
		result, err := tx.ExecContext(ctx, `
INSERT INTO strategy_indicator_definitions
(session_id, strategy_id, stream_key, indicator_key, name, type, pane, color,
 unit, description, config_json, protocol_version, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,NOW())
ON CONFLICT (session_id, stream_key, indicator_key) DO NOTHING`,
			definition.SessionID,
			definition.StrategyID,
			definition.StreamKey,
			definition.IndicatorKey,
			definition.Name,
			definition.Type,
			definition.Pane,
			definition.Color,
			definition.Unit,
			definition.Description,
			definition.ConfigJSON,
			definition.ProtocolVersion,
		)
		if err != nil {
			return 0, 0, err
		}
		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return 0, 0, err
		}
		if rowsAffected > 0 {
			definitionsSaved++
			continue
		}
		var (
			existing    domain.StrategyIndicatorDefinitionV2
			configEqual bool
		)
		if err := tx.QueryRowContext(ctx, `
SELECT session_id, strategy_id, stream_key, indicator_key, name, type, pane,
       color, unit, description, config_json::text, protocol_version,
       config_json = $4::jsonb
FROM strategy_indicator_definitions
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3
FOR UPDATE`,
			definition.SessionID,
			definition.StreamKey,
			definition.IndicatorKey,
			definition.ConfigJSON,
		).Scan(
			&existing.SessionID,
			&existing.StrategyID,
			&existing.StreamKey,
			&existing.IndicatorKey,
			&existing.Name,
			&existing.Type,
			&existing.Pane,
			&existing.Color,
			&existing.Unit,
			&existing.Description,
			&existing.ConfigJSON,
			&existing.ProtocolVersion,
			&configEqual,
		); err != nil {
			return 0, 0, err
		}
		if !configEqual ||
			!sameStrategyIndicatorDefinitionV2Metadata(existing, definition) {
			return 0, 0, fmt.Errorf(
				"%w: indicator definition changed for %s/%s",
				ErrConflict,
				definition.StreamKey,
				definition.IndicatorKey,
			)
		}
	}

	chunksSaved := 0
	for _, chunk := range chunks {
		payloadSessionID := strings.TrimSpace(chunk.SessionID)
		if payloadSessionID != "" && payloadSessionID != sessionID {
			return 0, 0, fmt.Errorf(
				"%w: indicator chunk session_id does not match request",
				ErrConflict,
			)
		}
		chunk.SessionID = sessionID
		if chunk.Finalized {
			return 0, 0, fmt.Errorf(
				"%w: save cannot finalize an indicator chunk",
				ErrConflict,
			)
		}
		existing, found, err := loadStrategyIndicatorChunkV2ForUpdate(
			ctx,
			tx,
			chunk.SessionID,
			chunk.StreamKey,
			chunk.IndicatorKey,
			chunk.ChunkIndex,
		)
		if err != nil {
			return 0, 0, err
		}
		if !found {
			inserted, err := insertStrategyIndicatorChunkV2(ctx, tx, chunk)
			if err != nil {
				return 0, 0, err
			}
			if inserted {
				chunksSaved++
				continue
			}
			existing, found, err = loadStrategyIndicatorChunkV2ForUpdate(
				ctx,
				tx,
				chunk.SessionID,
				chunk.StreamKey,
				chunk.IndicatorKey,
				chunk.ChunkIndex,
			)
			if err != nil {
				return 0, 0, err
			}
			if !found {
				return 0, 0, fmt.Errorf(
					"%w: indicator chunk disappeared after insert conflict",
					ErrConflict,
				)
			}
		}
		if sameStrategyIndicatorChunkV2(existing, chunk) {
			continue
		}
		if err := validateStrategyIndicatorChunkV2Append(existing, chunk); err != nil {
			return 0, 0, err
		}
		markersJSON, err := marshalStrategyIndicatorMarkersV2(chunk.Markers)
		if err != nil {
			return 0, 0, err
		}
		result, err := tx.ExecContext(ctx, `
UPDATE strategy_indicator_chunks
SET end_sequence=$6,
    end_time_ms=$7,
    count=$8,
    times_ms=$9,
    scalar_values=$10,
    markers_json=$11::jsonb,
    revision=$12,
    protocol_version=$13,
    updated_at=NOW()
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3
  AND chunk_index=$4 AND finalized=FALSE AND revision=$5`,
			chunk.SessionID,
			chunk.StreamKey,
			chunk.IndicatorKey,
			chunk.ChunkIndex,
			existing.Revision,
			chunk.EndSequence,
			chunk.EndTimeMS,
			chunk.Count,
			pq.Array(chunk.TimesMS),
			pq.Array(nullableFloat64Values(chunk.ScalarValues)),
			string(markersJSON),
			chunk.Revision,
			chunk.ProtocolVersion,
		)
		if err != nil {
			return 0, 0, err
		}
		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return 0, 0, err
		}
		if rowsAffected != 1 {
			return 0, 0, fmt.Errorf(
				"%w: indicator chunk changed concurrently",
				ErrConflict,
			)
		}
		chunksSaved++
	}

	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return definitionsSaved, chunksSaved, nil
}

func (r *TimescaleRepository) FinalizeStrategyIndicatorChunksV2(
	ctx context.Context,
	sessionID string,
	chunks []domain.StrategyIndicatorChunkFinalizationV2,
) (int, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck
	finalized := 0
	for _, chunk := range chunks {
		result, err := tx.ExecContext(ctx, `
UPDATE strategy_indicator_chunks
SET finalized=TRUE, updated_at=NOW()
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3
  AND chunk_index=$4 AND revision=$5 AND finalized=FALSE`,
			sessionID,
			chunk.StreamKey,
			chunk.IndicatorKey,
			chunk.ChunkIndex,
			chunk.ExpectedRevision,
		)
		if err != nil {
			return 0, err
		}
		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		if rowsAffected == 1 {
			finalized++
			continue
		}
		var revision uint64
		var alreadyFinalized bool
		err = tx.QueryRowContext(ctx, `
SELECT revision, finalized
FROM strategy_indicator_chunks
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3 AND chunk_index=$4
FOR UPDATE`,
			sessionID,
			chunk.StreamKey,
			chunk.IndicatorKey,
			chunk.ChunkIndex,
		).Scan(&revision, &alreadyFinalized)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, ErrNotFound
		}
		if err != nil {
			return 0, err
		}
		if revision != chunk.ExpectedRevision || !alreadyFinalized {
			return 0, fmt.Errorf(
				"%w: indicator finalization revision mismatch",
				ErrConflict,
			)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return finalized, nil
}

func (r *TimescaleRepository) ListStrategyIndicatorDefinitionsV2(
	ctx context.Context,
	sessionID string,
	streamKey string,
) ([]domain.StrategyIndicatorDefinitionV2, error) {
	query := `
SELECT session_id, strategy_id, stream_key, indicator_key, name, type, pane,
       color, unit, description, config_json::text, protocol_version
FROM strategy_indicator_definitions
WHERE session_id=$1`
	args := []any{sessionID}
	if strings.TrimSpace(streamKey) != "" {
		args = append(args, strings.TrimSpace(streamKey))
		query += fmt.Sprintf(" AND stream_key=$%d", len(args))
	}
	query += " ORDER BY stream_key, indicator_key"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.StrategyIndicatorDefinitionV2
	for rows.Next() {
		var definition domain.StrategyIndicatorDefinitionV2
		if err := rows.Scan(
			&definition.SessionID,
			&definition.StrategyID,
			&definition.StreamKey,
			&definition.IndicatorKey,
			&definition.Name,
			&definition.Type,
			&definition.Pane,
			&definition.Color,
			&definition.Unit,
			&definition.Description,
			&definition.ConfigJSON,
			&definition.ProtocolVersion,
		); err != nil {
			return nil, err
		}
		out = append(out, definition)
	}
	return out, rows.Err()
}

func (r *TimescaleRepository) ListStrategyIndicatorChunksV2(
	ctx context.Context,
	filter StrategyIndicatorChunkFilter,
) ([]domain.StrategyIndicatorChunkV2, error) {
	query := `
SELECT session_id, stream_key, indicator_key, chunk_index, start_sequence,
       end_sequence, start_time_ms, end_time_ms, interval_ms, count, times_ms,
       scalar_values, markers_json::text, revision, finalized, protocol_version
FROM strategy_indicator_chunks
WHERE session_id=$1 AND stream_key=$2
  AND end_time_ms >= $3 AND start_time_ms <= $4`
	args := []any{
		filter.SessionID,
		filter.StreamKey,
		filter.StartTimeMS,
		filter.EndTimeMS,
	}
	keys := trimRepositoryStrings(filter.IndicatorKeys)
	if len(keys) > 0 {
		placeholders := make([]string, 0, len(keys))
		for _, key := range keys {
			args = append(args, key)
			placeholders = append(
				placeholders,
				fmt.Sprintf("$%d", len(args)),
			)
		}
		query += " AND indicator_key IN (" +
			strings.Join(placeholders, ",") + ")"
	}
	query += " ORDER BY indicator_key, chunk_index"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.StrategyIndicatorChunkV2
	for rows.Next() {
		chunk, err := scanStrategyIndicatorChunkV2(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk)
	}
	return out, rows.Err()
}

type strategyIndicatorChunkV2Scanner interface {
	Scan(dest ...any) error
}

func loadStrategyIndicatorChunkV2ForUpdate(
	ctx context.Context,
	tx *sql.Tx,
	sessionID string,
	streamKey string,
	indicatorKey string,
	chunkIndex uint32,
) (domain.StrategyIndicatorChunkV2, bool, error) {
	chunk, err := scanStrategyIndicatorChunkV2(tx.QueryRowContext(ctx, `
SELECT session_id, stream_key, indicator_key, chunk_index, start_sequence,
       end_sequence, start_time_ms, end_time_ms, interval_ms, count, times_ms,
       scalar_values, markers_json::text, revision, finalized, protocol_version
FROM strategy_indicator_chunks
WHERE session_id=$1 AND stream_key=$2 AND indicator_key=$3 AND chunk_index=$4
FOR UPDATE`,
		sessionID,
		streamKey,
		indicatorKey,
		chunkIndex,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.StrategyIndicatorChunkV2{}, false, nil
	}
	return chunk, err == nil, err
}

func scanStrategyIndicatorChunkV2(
	scanner strategyIndicatorChunkV2Scanner,
) (domain.StrategyIndicatorChunkV2, error) {
	var chunk domain.StrategyIndicatorChunkV2
	var times pq.Int64Array
	var scalars []sql.NullFloat64
	var markersJSON string
	if err := scanner.Scan(
		&chunk.SessionID,
		&chunk.StreamKey,
		&chunk.IndicatorKey,
		&chunk.ChunkIndex,
		&chunk.StartSequence,
		&chunk.EndSequence,
		&chunk.StartTimeMS,
		&chunk.EndTimeMS,
		&chunk.IntervalMS,
		&chunk.Count,
		&times,
		pq.Array(&scalars),
		&markersJSON,
		&chunk.Revision,
		&chunk.Finalized,
		&chunk.ProtocolVersion,
	); err != nil {
		return domain.StrategyIndicatorChunkV2{}, err
	}
	chunk.TimesMS = append([]int64(nil), times...)
	chunk.ScalarValues = make([]*float64, len(scalars))
	for index, scalar := range scalars {
		if scalar.Valid {
			value := scalar.Float64
			chunk.ScalarValues[index] = &value
		}
	}
	if err := json.Unmarshal([]byte(markersJSON), &chunk.Markers); err != nil {
		return domain.StrategyIndicatorChunkV2{}, err
	}
	return chunk, nil
}

func insertStrategyIndicatorChunkV2(
	ctx context.Context,
	tx *sql.Tx,
	chunk domain.StrategyIndicatorChunkV2,
) (bool, error) {
	markersJSON, err := marshalStrategyIndicatorMarkersV2(chunk.Markers)
	if err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO strategy_indicator_chunks
(session_id, stream_key, indicator_key, chunk_index, start_sequence,
 end_sequence, start_time_ms, end_time_ms, interval_ms, count, times_ms,
 scalar_values, markers_json, revision, finalized, protocol_version, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14,FALSE,$15,NOW())
ON CONFLICT (session_id, stream_key, indicator_key, chunk_index) DO NOTHING`,
		chunk.SessionID,
		chunk.StreamKey,
		chunk.IndicatorKey,
		chunk.ChunkIndex,
		chunk.StartSequence,
		chunk.EndSequence,
		chunk.StartTimeMS,
		chunk.EndTimeMS,
		chunk.IntervalMS,
		chunk.Count,
		pq.Array(chunk.TimesMS),
		pq.Array(nullableFloat64Values(chunk.ScalarValues)),
		string(markersJSON),
		chunk.Revision,
		chunk.ProtocolVersion,
	)
	if err != nil {
		return false, err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return rowsAffected == 1, nil
}

func nullableFloat64Values(values []*float64) []sql.NullFloat64 {
	out := make([]sql.NullFloat64, len(values))
	for index, value := range values {
		if value != nil {
			out[index] = sql.NullFloat64{Float64: *value, Valid: true}
		}
	}
	return out
}

func marshalStrategyIndicatorMarkersV2(
	markers []domain.StrategyIndicatorMarkerV2,
) ([]byte, error) {
	if markers == nil {
		return []byte("[]"), nil
	}
	return json.Marshal(markers)
}

func sameStrategyIndicatorDefinitionV2Metadata(
	left domain.StrategyIndicatorDefinitionV2,
	right domain.StrategyIndicatorDefinitionV2,
) bool {
	left.ConfigJSON = ""
	right.ConfigJSON = ""
	return left == right
}

func sameStrategyIndicatorChunkV2(
	left domain.StrategyIndicatorChunkV2,
	right domain.StrategyIndicatorChunkV2,
) bool {
	return left.SessionID == right.SessionID &&
		left.StreamKey == right.StreamKey &&
		left.IndicatorKey == right.IndicatorKey &&
		left.ChunkIndex == right.ChunkIndex &&
		left.StartSequence == right.StartSequence &&
		left.EndSequence == right.EndSequence &&
		left.StartTimeMS == right.StartTimeMS &&
		left.EndTimeMS == right.EndTimeMS &&
		left.IntervalMS == right.IntervalMS &&
		left.Count == right.Count &&
		slices.Equal(left.TimesMS, right.TimesMS) &&
		nullableFloat64SlicesEqual(left.ScalarValues, right.ScalarValues) &&
		strategyIndicatorMarkersV2Equal(left.Markers, right.Markers) &&
		left.Revision == right.Revision &&
		left.Finalized == right.Finalized &&
		left.ProtocolVersion == right.ProtocolVersion
}

func validateStrategyIndicatorChunkV2Append(
	existing domain.StrategyIndicatorChunkV2,
	next domain.StrategyIndicatorChunkV2,
) error {
	conflict := func(reason string) error {
		return fmt.Errorf("%w: indicator chunk %s", ErrConflict, reason)
	}
	if existing.Finalized {
		return conflict("is finalized")
	}
	if next.Finalized {
		return conflict("save cannot finalize a chunk")
	}
	if next.Revision <= existing.Revision ||
		next.Count <= existing.Count {
		return conflict("revision/count did not advance")
	}
	if existing.SessionID != next.SessionID ||
		existing.StreamKey != next.StreamKey ||
		existing.IndicatorKey != next.IndicatorKey ||
		existing.ChunkIndex != next.ChunkIndex ||
		existing.StartSequence != next.StartSequence ||
		existing.StartTimeMS != next.StartTimeMS ||
		existing.IntervalMS != next.IntervalMS ||
		existing.ProtocolVersion != next.ProtocolVersion {
		return conflict("immutable fields changed")
	}
	if len(next.TimesMS) < len(existing.TimesMS) ||
		!slices.Equal(existing.TimesMS, next.TimesMS[:len(existing.TimesMS)]) {
		return conflict("time prefix changed")
	}
	if len(next.ScalarValues) < len(existing.ScalarValues) ||
		!nullableFloat64SlicesEqual(
			existing.ScalarValues,
			next.ScalarValues[:len(existing.ScalarValues)],
		) {
		return conflict("scalar prefix changed")
	}
	if len(next.Markers) < len(existing.Markers) ||
		!strategyIndicatorMarkersV2Equal(
			existing.Markers,
			next.Markers[:len(existing.Markers)],
		) {
		return conflict("marker prefix changed")
	}
	for _, marker := range next.Markers[len(existing.Markers):] {
		if marker.Sequence <= existing.EndSequence {
			return conflict("new marker does not belong to appended range")
		}
	}
	return nil
}

func strategyIndicatorMarkersV2Equal(
	left []domain.StrategyIndicatorMarkerV2,
	right []domain.StrategyIndicatorMarkerV2,
) bool {
	if len(left) != len(right) {
		return false
	}
	if len(left) == 0 {
		return true
	}
	return reflect.DeepEqual(left, right)
}

func nullableFloat64SlicesEqual(left []*float64, right []*float64) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] == nil || right[index] == nil {
			if left[index] != nil || right[index] != nil {
				return false
			}
			continue
		}
		if *left[index] != *right[index] {
			return false
		}
	}
	return true
}

func trimRepositoryStrings(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func (r *TimescaleRepository) ListSessionSnapshots(
	ctx context.Context,
	sessionID string,
	userID int64,
	limit, offset int,
) ([]domain.SnapshotRow, int64, bool, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}

	// Fetch limit+1 rows to compute ``has_more`` without scanning the page;
	// the session-wide total (used by the pager's First / Last / jump
	// controls) comes from a separate COUNT(*) query below.
	fetch := limit + 1

	whereClause := "WHERE session_id = $1"
	listArgs := []any{sessionID}
	countArgs := []any{sessionID}
	if userID > 0 {
		whereClause += " AND user_id = $2"
		listArgs = append(listArgs, userID)
		countArgs = append(countArgs, userID)
	}

	listQuery := `
		SELECT time, portfolio_id, snapshot_reason, total_value, wallet_balance, available_balance,
		       COALESCE(snapshot_json->'futures', '{}'::jsonb)::text,
		       COALESCE(snapshot_json->'spot', '{}'::jsonb)::text,
		       COALESCE(session_id, ''), COALESCE(strategy_id, 0)
		FROM portfolio_snapshots ` + whereClause + ` ORDER BY time DESC`
	listQuery += fmt.Sprintf(" LIMIT $%d OFFSET $%d", len(listArgs)+1, len(listArgs)+2)
	listArgs = append(listArgs, fetch, offset)

	rows, err := r.db.QueryContext(ctx, listQuery, listArgs...)
	if err != nil {
		return nil, 0, false, err
	}
	defer rows.Close()
	result := make([]domain.SnapshotRow, 0, limit)
	for rows.Next() {
		var s domain.SnapshotRow
		var reason int16
		if err := rows.Scan(&s.Time, &s.PortfolioID, &reason, &s.TotalValue, &s.WalletBalance,
			&s.AvailableBalance, &s.FuturesJSON, &s.SpotJSON, &s.SessionID, &s.StrategyID); err != nil {
			return nil, 0, false, err
		}
		s.SnapshotReason = domain.SnapshotReason(reason)
		result = append(result, s)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, false, err
	}
	hasMore := len(result) > limit
	if hasMore {
		result = result[:limit]
	}

	var total int64
	if err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM portfolio_snapshots `+whereClause, countArgs...,
	).Scan(&total); err != nil {
		return nil, 0, false, err
	}

	return result, total, hasMore, nil
}

func scanSession(s interface{ Scan(...any) error }) (domain.StrategySession, error) {
	var sess domain.StrategySession
	var strategyID, startMs, endMs sql.NullInt64
	var completedAt, startedAt sql.NullTime
	var runtimeID, runtimeSource, runtimeName, sessionType, runtimeVersion, sessionName sql.NullString
	var errorCode, errorMessage, errorDetailJSON sql.NullString
	var env, statusCode int16
	if err := s.Scan(
		&sess.SessionID, &sess.PortfolioID, &sess.UserID, &strategyID, &env, &statusCode, &sess.Interval,
		&startMs, &endMs, &sess.BarsProcessed, &sess.Error, &errorCode, &errorMessage, &errorDetailJSON,
		&runtimeID, &runtimeSource, &runtimeName, &sessionType, &runtimeVersion, &sessionName,
		&sess.IndicatorFinalizationPending,
		&startedAt, &completedAt, &sess.CreatedAt, &sess.LaunchOperationID,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.StrategySession{}, ErrNotFound
		}
		return domain.StrategySession{}, err
	}
	sess.Environment = domain.Environment(env)
	sess.Status = sessionStatusText(statusCode)
	if strategyID.Valid {
		sess.StrategyID = strategyID.Int64
	}
	if startMs.Valid {
		v := startMs.Int64
		sess.StartTimeMs = &v
	}
	if endMs.Valid {
		v := endMs.Int64
		sess.EndTimeMs = &v
	}
	if completedAt.Valid {
		sess.CompletedAt = &completedAt.Time
	}
	if startedAt.Valid {
		sess.StartedAt = startedAt.Time
	}
	if runtimeID.Valid {
		sess.RuntimeID = runtimeID.String
	}
	if runtimeSource.Valid {
		sess.RuntimeSource = runtimeSource.String
	}
	if runtimeName.Valid {
		sess.RuntimeName = runtimeName.String
	}
	if sessionType.Valid {
		sess.SessionType = sessionType.String
	}
	if runtimeVersion.Valid {
		sess.RuntimeVersion = runtimeVersion.String
	}
	if sessionName.Valid {
		sess.SessionName = sessionName.String
	}
	if errorCode.Valid {
		sess.ErrorCode = errorCode.String
	}
	if errorMessage.Valid {
		sess.ErrorMessage = errorMessage.String
	}
	if errorDetailJSON.Valid {
		sess.ErrorDetailJSON = errorDetailJSON.String
	}
	sess.SessionType = normalizeSessionType(sess.Environment, sess.SessionType)
	sess.RuntimeVersion = normalizeRuntimeVersion(sess.RuntimeVersion)
	return sess, nil
}

func (r *TimescaleRepository) attachSessionTargetFacts(
	ctx context.Context,
	session *domain.StrategySession,
) error {
	facts, err := r.ListSessionTargetFacts(ctx, session.SessionID)
	if err != nil {
		return err
	}
	session.TargetFacts = facts
	return nil
}

// --- Portfolio strategy mount management ---

func (r *TimescaleRepository) MountStrategy(ctx context.Context, portfolioID, strategyID int64) error {
	_, err := r.sqlExec.ExecContext(ctx, `
		INSERT INTO portfolio_strategies (portfolio_id, strategy_id, active, mounted_at)
		VALUES ($1, $2, false, NOW())
		ON CONFLICT (portfolio_id, strategy_id) DO NOTHING`,
		portfolioID, strategyID)
	return err
}

func (r *TimescaleRepository) UnmountStrategy(ctx context.Context, portfolioID, strategyID int64) error {
	res, err := r.sqlExec.ExecContext(ctx,
		`DELETE FROM portfolio_strategies WHERE portfolio_id = $1 AND strategy_id = $2`,
		portfolioID, strategyID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ActivateStrategy sets the specified strategy as active for the portfolio, clearing any previous active entry.
// Uses a transaction to atomically deactivate all then activate the target.
func (r *TimescaleRepository) ActivateStrategy(ctx context.Context, portfolioID, strategyID int64) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	if _, err := tx.ExecContext(ctx,
		`UPDATE portfolio_strategies SET active = false WHERE portfolio_id = $1`, portfolioID); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE portfolio_strategies SET active = true WHERE portfolio_id = $1 AND strategy_id = $2`,
		portfolioID, strategyID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return tx.Commit()
}

func (r *TimescaleRepository) DeactivateStrategy(ctx context.Context, portfolioID, strategyID int64) error {
	res, err := r.sqlExec.ExecContext(ctx,
		`UPDATE portfolio_strategies SET active = false WHERE portfolio_id = $1 AND strategy_id = $2`,
		portfolioID, strategyID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *TimescaleRepository) ListPortfolioStrategies(ctx context.Context, portfolioID int64) ([]domain.PortfolioStrategy, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT s.strategy_id, s.user_id, s.name, s.version, s.description, '' AS code, s.archived, s.created_at,
		       s.runtime_version, s.runtime_profile, as2.active, as2.mounted_at
		FROM portfolio_strategies as2
		JOIN strategies s ON s.strategy_id = as2.strategy_id
		WHERE as2.portfolio_id = $1
		ORDER BY as2.mounted_at DESC`, portfolioID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []domain.PortfolioStrategy
	for rows.Next() {
		var entry domain.PortfolioStrategy
		entry.PortfolioID = portfolioID
		if err := rows.Scan(
			&entry.Strategy.StrategyID, &entry.Strategy.UserID, &entry.Strategy.Name, &entry.Strategy.Version,
			&entry.Strategy.Description, &entry.Strategy.Code, &entry.Strategy.Archived, &entry.Strategy.CreatedAt,
			&entry.Strategy.RuntimeVersion, &entry.Strategy.RuntimeProfile, &entry.Active, &entry.MountedAt,
		); err != nil {
			return nil, err
		}
		entry.Strategy.RuntimeVersion = normalizeRuntimeVersion(entry.Strategy.RuntimeVersion)
		entry.Strategy.RuntimeProfile = normalizeRuntimeProfile(entry.Strategy.RuntimeProfile)
		entry.StrategyID = entry.Strategy.StrategyID
		result = append(result, entry)
	}
	return result, rows.Err()
}

func (r *TimescaleRepository) GetActiveStrategy(ctx context.Context, portfolioID int64) (domain.Strategy, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT s.strategy_id, s.user_id, s.name, s.version, s.description, s.code, s.archived, s.created_at,
		       s.runtime_version, s.runtime_profile
		FROM portfolio_strategies as2
		JOIN strategies s ON s.strategy_id = as2.strategy_id
		WHERE as2.portfolio_id = $1 AND as2.active = true
		LIMIT 1`, portfolioID)
	return scanStrategy(row)
}

// SaveSnapshot reads the current wallet state from portfolios table and writes a snapshot row.
// Reason > 0 indicates an event-driven snapshot; reason = 0 is used for initial_seed.
// strategyID=0 means no strategy (manual or system-triggered snapshot).
func (r *TimescaleRepository) SaveSnapshot(ctx context.Context, portfolioID int64, reason domain.SnapshotReason, strategyID int64, sessionID string, snapshotTime time.Time) error {
	// Read current state from portfolios table
	info, err := r.GetPortfolioState(ctx, portfolioID)
	if err != nil {
		return fmt.Errorf("get portfolio state for snapshot: %w", err)
	}

	snapshotJSON, err := marshalPortfolioSnapshotJSON(portfolioSnapshotJSON{Futures: info.Futures, Spot: info.Spot})
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	var sid *int64
	if strategyID != 0 {
		sid = &strategyID
	}
	var sessID *string
	if sessionID != "" {
		sessID = &sessionID
	}

	recordedAt := snapshotTime.UTC()
	if recordedAt.IsZero() {
		recordedAt = time.Now().UTC()
	}
	res, err := r.sqlExec.ExecContext(ctx, `
		INSERT INTO portfolio_snapshots
			(time, portfolio_id, user_id, environment, total_value, wallet_balance, available_balance, snapshot_reason, strategy_id, session_id, snapshot_json)
		SELECT $1, a.portfolio_id, a.user_id, a.environment, $2, $3, $4, $5, $6, $7, $8
		FROM portfolios a
		WHERE a.portfolio_id = $9`,
		recordedAt,
		info.TotalValue, info.WalletBalance, info.AvailableBalance,
		int16(reason), sid, sessID, snapshotJSON, info.PortfolioID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// SaveReconciliationRun persists one Phase C shadow-compare run.
// Both snapshots are stored as canonical JSON so future providers can reuse
// the same table layout without provider-specific schema.
//
// Unlike SaveSnapshot, this method does NOT join the portfolios table — the
// caller (reconciliation goroutine) already has both snapshots in memory and
// is writing the audit record; there is no live state to re-read.
func (r *TimescaleRepository) SaveReconciliationRun(ctx context.Context, run domain.ReconciliationRun) error {
	if err := validateReconciliationSpotSnapshots(run); err != nil {
		return err
	}
	// Always serialize as a JSON array (not null) so downstream consumers
	// can unconditionally iterate.
	if run.FieldDiffs == nil {
		run.FieldDiffs = []domain.FieldDiff{}
	}
	if run.AdvisoryDiffs == nil {
		run.AdvisoryDiffs = []domain.FieldDiff{}
	}
	if run.VenueDiffs == nil {
		run.VenueDiffs = []domain.VenueReconciliationDiff{}
	}

	portfolioDiffJSON, err := json.Marshal(reconciliationPortfolioDiffJSON{
		ExchangeSnapshot: run.ExchangeSnapshot,
		LocalSnapshot:    run.LocalSnapshot,
		FieldDiffs:       run.FieldDiffs,
		AdvisoryDiffs:    run.AdvisoryDiffs,
	})
	if err != nil {
		return fmt.Errorf("marshal portfolio_diff_json: %w", err)
	}
	venueDiffsJSON, err := json.Marshal(reconciliationVenueDiffJSON(run.VenueDiffs))
	if err != nil {
		return fmt.Errorf("marshal venue_diffs_json: %w", err)
	}

	var sid *int64
	if run.StrategyID != 0 {
		sid = &run.StrategyID
	}
	var sessID *string
	if run.SessionID != "" {
		sessID = &run.SessionID
	}
	runID := strings.TrimSpace(run.RunID)
	if runID == "" {
		runID = uuid.NewString()
	}
	runTime := run.Time
	if runTime.IsZero() {
		runTime = time.Now().UTC()
	}
	env := run.Environment
	if env != domain.EnvironmentDemo && env != domain.EnvironmentLive {
		env = domain.EnvironmentBacktest
	}
	repairStatus := strings.TrimSpace(run.RepairStatus)
	if repairStatus == "" {
		repairStatus = "compare_only"
	}
	repairedIdentitiesJSON, err := json.Marshal(run.RepairedIdentities)
	if err != nil {
		return fmt.Errorf("marshal repaired identities: %w", err)
	}

	_, err = r.sqlExec.ExecContext(ctx, `
		INSERT INTO reconciliation_runs
			(time, run_id, portfolio_id, user_id, session_id, strategy_id, environment, snapshot_reason, run_type,
			 hard_pass, soft_pass, portfolio_diff_json, venue_diffs_json, repair_source, repair_status, repaired_identities_json)
		VALUES
			($1, $2, $3, $4, $5, $6, $7, $8, $9,
			 $10, $11, $12, $13, $14, $15, $16)`,
		runTime.UTC(), runID, run.PortfolioID, run.UserID, sessID, sid,
		int16(env), int16(run.SnapshotReason), string(run.RunType),
		run.HardPass, run.SoftPass, portfolioDiffJSON, venueDiffsJSON,
		strings.TrimSpace(run.RepairSource), repairStatus, repairedIdentitiesJSON)
	return err
}

func (r *TimescaleRepository) FindSpotRepair(ctx context.Context, runID string) (reconciliation.SpotRepairResult, bool, error) {
	return scanSpotRepair(r.db.QueryRowContext(ctx, `
		SELECT run_id, repair_source, repair_status, hard_pass, soft_pass, repaired_identities_json
		FROM reconciliation_runs
		WHERE run_id = $1 AND repair_status IN ('succeeded', 'failed')
		ORDER BY time DESC
		LIMIT 1`, strings.TrimSpace(runID)))
}

// BeginSpotRepair persists the synchronous durability tombstone required by a
// Spot stop-and-close failure before the RPC is allowed to return. It is
// idempotent only for the same run and ownership facts.
func (r *TimescaleRepository) BeginSpotRepair(ctx context.Context, req reconciliation.SpotRepairRequest) error {
	if r == nil || r.db == nil {
		return errors.New("Spot repair repository is unavailable")
	}
	if strings.TrimSpace(req.RunID) == "" || req.PortfolioID <= 0 || req.VenueID <= 0 || req.UserID <= 0 ||
		req.Exchange != domain.ExchangeBinance || req.Market != domain.MarketSpot ||
		(req.Environment != domain.EnvironmentDemo && req.Environment != domain.EnvironmentLive) ||
		req.RepairSource != reconciliation.SpotRepairSourceStopClose {
		return errors.New("invalid pending Spot close repair request")
	}
	runTime := req.TriggeredAt
	if runTime.IsZero() {
		runTime = time.Now().UTC()
	}
	venueFacts, err := json.Marshal([]map[string]any{{
		"venue_id": req.VenueID, "exchange": req.Exchange,
		"environment": req.Environment, "market": req.Market,
	}})
	if err != nil {
		return fmt.Errorf("encode pending Spot repair route: %w", err)
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin pending Spot repair: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, strings.TrimSpace(req.RunID)); err != nil {
		return fmt.Errorf("lock pending Spot repair run: %w", err)
	}

	verifyPending := func() (bool, error) {
		var portfolioID, userID int64
		var sessionID, source, status string
		var strategyID sql.NullInt64
		var environment int16
		err := tx.QueryRowContext(ctx, `
			SELECT portfolio_id, user_id, session_id, strategy_id, environment, repair_source, repair_status
			FROM reconciliation_runs
			WHERE run_id=$1 AND repair_status='pending'
			ORDER BY time DESC LIMIT 1`, strings.TrimSpace(req.RunID)).Scan(
			&portfolioID, &userID, &sessionID, &strategyID, &environment, &source, &status,
		)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("verify pending Spot repair: %w", err)
		}
		if portfolioID != req.PortfolioID || userID != req.UserID || sessionID != strings.TrimSpace(req.SessionID) ||
			domain.Environment(environment) != req.Environment || source != string(req.RepairSource) || status != "pending" ||
			(strategyID.Valid != (req.StrategyID > 0)) || (strategyID.Valid && strategyID.Int64 != req.StrategyID) {
			return false, errors.New("pending Spot repair run_id conflicts with existing ownership facts")
		}
		return true, nil
	}

	if found, err := verifyPending(); err != nil {
		return err
	} else if found {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit existing pending Spot repair: %w", err)
		}
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO reconciliation_runs (
			time, run_id, portfolio_id, user_id, session_id, strategy_id, environment,
			snapshot_reason, run_type, hard_pass, soft_pass, portfolio_diff_json,
			venue_diffs_json, repair_source, repair_status, repaired_identities_json
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,false,false,'{}'::jsonb,$10::jsonb,$11,'pending','[]'::jsonb)
		`,
		runTime.UTC(), strings.TrimSpace(req.RunID), req.PortfolioID, req.UserID,
		strings.TrimSpace(req.SessionID), nullableRepairStrategyID(req.StrategyID), int16(req.Environment),
		int16(domain.SnapshotReasonRestartRecovery), string(domain.ReconciliationRunEvent),
		string(venueFacts), string(req.RepairSource),
	); err != nil {
		return fmt.Errorf("insert pending Spot repair: %w", err)
	}
	if found, err := verifyPending(); err != nil {
		return err
	} else if !found {
		return errors.New("pending Spot repair was not persisted")
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit pending Spot repair: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) ReadSpotRepairLocalState(ctx context.Context, req reconciliation.SpotRepairRequest) (domain.OnlinePortfolioInfo, error) {
	venue, err := r.GetVenue(ctx, req.VenueID, req.UserID)
	if err != nil {
		return domain.OnlinePortfolioInfo{}, err
	}
	if venue.PortfolioID == nil || *venue.PortfolioID != req.PortfolioID || venue.Exchange != req.Exchange ||
		venue.Environment != req.Environment || venue.Market != req.Market {
		return domain.OnlinePortfolioInfo{}, ErrPermissionDenied
	}
	return r.GetVenueWalletState(ctx, req.VenueID, req.UserID)
}

func (r *TimescaleRepository) ApplySpotRepair(ctx context.Context, commit reconciliation.SpotRepairCommit) (reconciliation.SpotRepairResult, error) {
	req := commit.Request
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("begin Spot repair: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, req.RunID); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("lock Spot repair run: %w", err)
	}
	if existing, found, err := findSpotRepairTx(ctx, tx, req.RunID); err != nil {
		return reconciliation.SpotRepairResult{}, err
	} else if found {
		return existing, tx.Commit()
	}

	var portfolioID sql.NullInt64
	var userID int64
	var exchangeCode, environmentCode, marketCode int16
	if err := tx.QueryRowContext(ctx, `
		SELECT portfolio_id, user_id, exchange, environment, market
		FROM venues WHERE venue_id = $1 FOR UPDATE`, req.VenueID,
	).Scan(&portfolioID, &userID, &exchangeCode, &environmentCode, &marketCode); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("lock Spot repair Venue: %w", err)
	}
	if !portfolioID.Valid || portfolioID.Int64 != req.PortfolioID || userID != req.UserID ||
		domain.Exchange(exchangeCode) != req.Exchange || domain.Environment(environmentCode) != req.Environment ||
		domain.Market(marketCode) != req.Market || req.Market != domain.MarketSpot {
		return reconciliation.SpotRepairResult{}, ErrPermissionDenied
	}

	var currentSnapshotRaw []byte
	var currentTotal, currentWallet, currentAvailable float64
	if err := tx.QueryRowContext(ctx, `
		SELECT snapshot_json, total_value, wallet_balance, available_balance
		FROM portfolios WHERE portfolio_id = $1 AND user_id = $2 FOR UPDATE`, req.PortfolioID, req.UserID,
	).Scan(&currentSnapshotRaw, &currentTotal, &currentWallet, &currentAvailable); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("lock Spot repair Portfolio: %w", err)
	}
	var currentSnapshot portfolioSnapshotJSON
	if len(currentSnapshotRaw) > 0 {
		var err error
		currentSnapshot, err = unmarshalPortfolioSnapshotJSON(currentSnapshotRaw, "current Portfolio snapshot")
		if err != nil {
			return reconciliation.SpotRepairResult{}, err
		}
	}

	var oldTotal, oldWallet, oldAvailable float64
	err = tx.QueryRowContext(ctx, `
		SELECT total_value, wallet_balance, available_balance
		FROM venue_wallet_states WHERE venue_id = $1 FOR UPDATE`, req.VenueID,
	).Scan(&oldTotal, &oldWallet, &oldAvailable)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("lock current Spot Venue wallet: %w", err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		oldTotal, oldWallet, oldAvailable = 0, 0, 0
	}

	authoritative := commit.Authoritative
	authoritative.PortfolioID = req.PortfolioID
	authoritative.Environment = req.Environment
	updatedAt := authoritative.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = req.TriggeredAt
	}
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	authoritative.UpdatedAt = updatedAt.UTC()
	venueSnapshotJSON, err := marshalPortfolioSnapshotJSON(portfolioSnapshotJSON{Spot: authoritative.Spot})
	if err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("encode authoritative Spot Venue wallet: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO venue_wallet_states (
			venue_id, portfolio_id, user_id, exchange, environment, market,
			total_value, wallet_balance, available_balance, snapshot_json, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (venue_id) DO UPDATE SET
			portfolio_id=EXCLUDED.portfolio_id, user_id=EXCLUDED.user_id,
			exchange=EXCLUDED.exchange, environment=EXCLUDED.environment, market=EXCLUDED.market,
			total_value=EXCLUDED.total_value, wallet_balance=EXCLUDED.wallet_balance,
			available_balance=EXCLUDED.available_balance, snapshot_json=EXCLUDED.snapshot_json,
			updated_at=EXCLUDED.updated_at`,
		req.VenueID, req.PortfolioID, req.UserID, int16(req.Exchange), int16(req.Environment), int16(req.Market),
		authoritative.TotalValue, authoritative.WalletBalance, authoritative.AvailableBalance, venueSnapshotJSON, authoritative.UpdatedAt,
	); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("replace authoritative Spot Venue wallet: %w", err)
	}

	newTotal := currentTotal - oldTotal + authoritative.TotalValue
	newWallet := currentWallet - oldWallet + authoritative.WalletBalance
	newAvailable := currentAvailable - oldAvailable + authoritative.AvailableBalance
	valuationUnavailable, err := spotValuationUnavailable(authoritative)
	if err != nil {
		return reconciliation.SpotRepairResult{}, err
	}
	if valuationUnavailable {
		newTotal, newWallet, newAvailable = currentTotal, currentWallet, currentAvailable
	}
	currentSnapshot.Spot = authoritative.Spot
	mergedSnapshotJSON, err := marshalPortfolioSnapshotJSON(currentSnapshot)
	if err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("encode repaired Portfolio snapshot: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE portfolios SET snapshot_json=$1, total_value=$2, wallet_balance=$3,
			available_balance=$4, state_updated_at=$5, updated_at=$5
		WHERE portfolio_id=$6 AND user_id=$7`,
		mergedSnapshotJSON, newTotal, newWallet, newAvailable, authoritative.UpdatedAt, req.PortfolioID, req.UserID,
	); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("replace repaired Portfolio state: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO portfolio_snapshots (
			time, portfolio_id, user_id, environment, total_value, wallet_balance,
			available_balance, snapshot_reason, strategy_id, session_id, snapshot_json
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		authoritative.UpdatedAt, req.PortfolioID, req.UserID, int16(req.Environment),
		newTotal, newWallet, newAvailable, int16(domain.SnapshotReasonReconciliationExchange),
		nullableRepairStrategyID(req.StrategyID), nullableRepairSessionID(req.SessionID), mergedSnapshotJSON,
	); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("archive repaired Portfolio snapshot: %w", err)
	}

	if err := insertSpotRepairRunTx(ctx, tx, commit, true, reconciliation.SpotRepairStatusSucceeded, ""); err != nil {
		return reconciliation.SpotRepairResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return reconciliation.SpotRepairResult{}, fmt.Errorf("commit Spot repair: %w", err)
	}
	return reconciliation.SpotRepairResult{
		RunID: req.RunID, RepairSource: req.RepairSource,
		RepairStatus: reconciliation.SpotRepairStatusSucceeded, HardPass: true, SoftPass: true,
		RepairedIdentities: append([]domain.SpotRepairIdentity(nil), commit.RepairedIdentities...),
	}, nil
}

func (r *TimescaleRepository) FailSpotRepair(ctx context.Context, failure reconciliation.SpotRepairFailure) error {
	req := failure.Request
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin failed Spot repair: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, req.RunID); err != nil {
		return fmt.Errorf("lock failed Spot repair run: %w", err)
	}
	if _, found, err := findSpotRepairTx(ctx, tx, req.RunID); err != nil {
		return err
	} else if found {
		return tx.Commit()
	}
	commit := reconciliation.SpotRepairCommit{Request: req}
	if err := insertSpotRepairRunTx(ctx, tx, commit, false, reconciliation.SpotRepairStatusFailed, failure.Cause); err != nil {
		return err
	}
	if strings.TrimSpace(req.SessionID) != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE strategy_sessions
			SET status=5, error=$1, error_code='SPOT_RECONCILIATION_FAILED', error_message=$1
			WHERE session_id=$2 AND portfolio_id=$3 AND user_id=$4 AND status=3`,
			failure.SessionError, req.SessionID, req.PortfolioID, req.UserID,
		); err != nil {
			return fmt.Errorf("mark failed Spot repair Session recoverable: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit failed Spot repair: %w", err)
	}
	return nil
}

func insertSpotRepairRunTx(ctx context.Context, tx *sql.Tx, commit reconciliation.SpotRepairCommit, pass bool, status, failureCause string) error {
	req := commit.Request
	if err := validateReconciliationSpotSnapshots(domain.ReconciliationRun{
		ExchangeSnapshot: commit.Authoritative,
		LocalSnapshot:    commit.Local,
		VenueDiffs: []domain.VenueReconciliationDiff{{
			ExchangeSnapshot: commit.Authoritative,
			LocalSnapshot:    commit.Local,
		}},
	}); err != nil {
		return err
	}
	portfolioDiff := reconciliationPortfolioDiffJSON{
		ExchangeSnapshot: commit.Authoritative, LocalSnapshot: commit.Local,
		FieldDiffs: commit.ObservedDiff.FieldDiffs, AdvisoryDiffs: commit.ObservedDiff.AdvisoryDiffs,
		FailureCause: failureCause,
	}
	portfolioDiffJSON, err := json.Marshal(portfolioDiff)
	if err != nil {
		return fmt.Errorf("encode Spot repair diff: %w", err)
	}
	venueDiffs := []domain.VenueReconciliationDiff{{
		VenueID: req.VenueID, Exchange: req.Exchange, Environment: req.Environment, Market: req.Market,
		ExchangeSnapshot: commit.Authoritative, LocalSnapshot: commit.Local,
		FieldDiffs: commit.ObservedDiff.FieldDiffs, AdvisoryDiffs: commit.ObservedDiff.AdvisoryDiffs,
		HardPass: pass, SoftPass: pass,
	}}
	venueDiffsJSON, err := json.Marshal(venueDiffs)
	if err != nil {
		return fmt.Errorf("encode Spot repair Venue diff: %w", err)
	}
	identitiesJSON, err := json.Marshal(commit.RepairedIdentities)
	if err != nil {
		return fmt.Errorf("encode Spot repaired identities: %w", err)
	}
	runTime := req.TriggeredAt
	if runTime.IsZero() {
		runTime = time.Now().UTC()
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO reconciliation_runs (
			time, run_id, portfolio_id, user_id, session_id, strategy_id, environment,
			snapshot_reason, run_type, hard_pass, soft_pass, portfolio_diff_json,
			venue_diffs_json, repair_source, repair_status, repaired_identities_json
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10,$11,$12,$13,$14,$15)`,
		runTime.UTC(), req.RunID, req.PortfolioID, req.UserID, strings.TrimSpace(req.SessionID),
		nullableRepairStrategyID(req.StrategyID), int16(req.Environment), int16(spotRepairSnapshotReason(req.RepairSource)),
		string(spotRepairRunType(req.RepairSource)), pass, portfolioDiffJSON, venueDiffsJSON,
		string(req.RepairSource), status, identitiesJSON,
	)
	if err != nil {
		return fmt.Errorf("insert Spot repair run: %w", err)
	}
	return nil
}

func findSpotRepairTx(ctx context.Context, tx *sql.Tx, runID string) (reconciliation.SpotRepairResult, bool, error) {
	return scanSpotRepair(tx.QueryRowContext(ctx, `
		SELECT run_id, repair_source, repair_status, hard_pass, soft_pass, repaired_identities_json
		FROM reconciliation_runs
		WHERE run_id=$1 AND repair_status IN ('succeeded', 'failed')
		ORDER BY time DESC LIMIT 1`, strings.TrimSpace(runID)))
}

type spotRepairRow interface{ Scan(...any) error }

func scanSpotRepair(row spotRepairRow) (reconciliation.SpotRepairResult, bool, error) {
	var result reconciliation.SpotRepairResult
	var source string
	var identitiesJSON []byte
	if err := row.Scan(&result.RunID, &source, &result.RepairStatus, &result.HardPass, &result.SoftPass, &identitiesJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return reconciliation.SpotRepairResult{}, false, nil
		}
		return reconciliation.SpotRepairResult{}, false, fmt.Errorf("scan Spot repair: %w", err)
	}
	result.RepairSource = reconciliation.SpotRepairSource(source)
	if len(identitiesJSON) > 0 {
		if err := json.Unmarshal(identitiesJSON, &result.RepairedIdentities); err != nil {
			return reconciliation.SpotRepairResult{}, false, fmt.Errorf("decode Spot repaired identities: %w", err)
		}
	}
	return result, true, nil
}

func spotValuationUnavailable(info domain.OnlinePortfolioInfo) (bool, error) {
	if info.TotalValue != 0 || info.WalletBalance != 0 || info.AvailableBalance != 0 {
		return false, nil
	}
	if err := info.Spot.Validate(); err != nil {
		return false, fmt.Errorf("validate Spot repair valuation: %w", err)
	}
	for _, asset := range info.Spot.Assets {
		free, _ := domain.ParseSpotDecimal(asset.FreeDecimal)
		locked, _ := domain.ParseSpotDecimal(asset.LockedDecimal)
		if free.Sign() != 0 || locked.Sign() != 0 {
			return true, nil
		}
	}
	return false, nil
}

func spotRepairSnapshotReason(source reconciliation.SpotRepairSource) domain.SnapshotReason {
	if source == reconciliation.SpotRepairSourceOrderEvent {
		return domain.SnapshotReasonOrderFill
	}
	if source == reconciliation.SpotRepairSourcePeriodic {
		return domain.SnapshotReasonPeriodicSample
	}
	return domain.SnapshotReasonRestartRecovery
}

func spotRepairRunType(source reconciliation.SpotRepairSource) domain.ReconciliationRunType {
	if source == reconciliation.SpotRepairSourcePeriodic {
		return domain.ReconciliationRunSampled
	}
	return domain.ReconciliationRunEvent
}

func nullableRepairStrategyID(value int64) any {
	if value <= 0 {
		return nil
	}
	return value
}

func nullableRepairSessionID(value string) any {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	return value
}

// ListReconciliationRuns returns persisted reconciliation runs for one session,
// newest first. The UI uses this to inspect checkpoint / event / sampled drift
// during Phase C3 smoke and calibration work.
//
// Offset-based paging: fetches “limit+1“ rows for the “has_more“ sentinel
// and runs a separate COUNT(*) for the session-wide “total“ (used by the
// pager's First / Last / jump-to-page controls).
func (r *TimescaleRepository) ListReconciliationRuns(
	ctx context.Context,
	sessionID string,
	userID int64,
	limit, offset int,
) ([]domain.ReconciliationRun, int64, bool, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	fetch := limit + 1

	rows, err := r.db.QueryContext(ctx, `
		SELECT
			time,
			run_id::text,
			portfolio_id,
			user_id,
			COALESCE(session_id, ''),
			COALESCE(strategy_id, 0),
			environment,
			snapshot_reason,
			run_type,
			portfolio_diff_json,
			venue_diffs_json,
			hard_pass,
			soft_pass,
			repair_source,
			repair_status,
			repaired_identities_json
		FROM reconciliation_runs
		WHERE user_id = $1
		  AND session_id = $2
		ORDER BY time DESC, run_id DESC
		LIMIT $3 OFFSET $4
	`, userID, sessionID, fetch, offset)
	if err != nil {
		return nil, 0, false, fmt.Errorf("query reconciliation runs: %w", err)
	}
	defer rows.Close()

	out := make([]domain.ReconciliationRun, 0)
	for rows.Next() {
		var run domain.ReconciliationRun
		var env int16
		var reason int16
		var portfolioDiffJSON []byte
		var venueDiffsJSON []byte
		var repairedIdentitiesJSON []byte
		var runType string
		if err := rows.Scan(
			&run.Time,
			&run.RunID,
			&run.PortfolioID,
			&run.UserID,
			&run.SessionID,
			&run.StrategyID,
			&env,
			&reason,
			&runType,
			&portfolioDiffJSON,
			&venueDiffsJSON,
			&run.HardPass,
			&run.SoftPass,
			&run.RepairSource,
			&run.RepairStatus,
			&repairedIdentitiesJSON,
		); err != nil {
			return nil, 0, false, fmt.Errorf("scan reconciliation run: %w", err)
		}
		run.Environment = domain.Environment(env)
		run.SnapshotReason = domain.SnapshotReason(reason)
		run.RunType = domain.ReconciliationRunType(runType)
		portfolioDiff, err := unmarshalReconciliationPortfolioDiffJSON(portfolioDiffJSON, "portfolio_diff_json for run "+run.RunID)
		if err != nil {
			return nil, 0, false, err
		}
		run.ExchangeSnapshot = portfolioDiff.ExchangeSnapshot
		run.LocalSnapshot = portfolioDiff.LocalSnapshot
		run.FieldDiffs = portfolioDiff.FieldDiffs
		run.AdvisoryDiffs = portfolioDiff.AdvisoryDiffs
		if len(venueDiffsJSON) > 0 {
			venueDiffs, err := unmarshalReconciliationVenueDiffJSON(venueDiffsJSON, "venue_diffs_json for run "+run.RunID)
			if err != nil {
				return nil, 0, false, err
			}
			run.VenueDiffs = []domain.VenueReconciliationDiff(venueDiffs)
		}
		if len(repairedIdentitiesJSON) > 0 {
			if err := json.Unmarshal(repairedIdentitiesJSON, &run.RepairedIdentities); err != nil {
				return nil, 0, false, fmt.Errorf("decode repaired identities for run %s: %w", run.RunID, err)
			}
		}
		if err := validateReconciliationSpotSnapshots(run); err != nil {
			return nil, 0, false, fmt.Errorf("decode reconciliation run %s: %w", run.RunID, err)
		}
		out = append(out, run)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, false, fmt.Errorf("iterate reconciliation runs: %w", err)
	}
	hasMore := len(out) > limit
	if hasMore {
		out = out[:limit]
	}

	var total int64
	if err := r.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM reconciliation_runs
		WHERE user_id = $1 AND session_id = $2
	`, userID, sessionID).Scan(&total); err != nil {
		return nil, 0, false, fmt.Errorf("count reconciliation runs: %w", err)
	}

	return out, total, hasMore, nil
}

// GetSessionReconciliationSummary returns session-wide aggregates over
// “reconciliation_runs“ so the SessionDetailPage tile can render the real
// total / hard fail / soft fail counts instead of the current-page slice.
func (r *TimescaleRepository) GetSessionReconciliationSummary(
	ctx context.Context,
	sessionID string,
	userID int64,
) (totalRuns, hardFailRuns, softFailRuns int64, err error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT
			COUNT(*),
			COUNT(*) FILTER (WHERE NOT hard_pass),
			COUNT(*) FILTER (WHERE NOT soft_pass)
		FROM reconciliation_runs
		WHERE user_id = $1 AND session_id = $2
	`, userID, sessionID)
	if scanErr := row.Scan(&totalRuns, &hardFailRuns, &softFailRuns); scanErr != nil {
		return 0, 0, 0, fmt.Errorf("scan reconciliation summary: %w", scanErr)
	}
	return totalRuns, hardFailRuns, softFailRuns, nil
}

// --- Notification management ---

func defaultNotificationSettings(userID int64) domain.NotificationSettings {
	return domain.NotificationSettings{
		UserID:          userID,
		Enabled:         true,
		SystemEnabled:   true,
		StrategyEnabled: true,
		CustomEnabled:   true,
	}
}

func defaultNotificationChannel(userID int64, channel string) domain.NotificationChannel {
	if strings.TrimSpace(channel) == "" {
		channel = domain.NotificationChannelTelegram
	}
	return domain.NotificationChannel{
		UserID:  userID,
		Channel: channel,
		Status:  domain.NotificationChannelStatusUnbound,
	}
}

func (r *TimescaleRepository) GetNotificationSettings(ctx context.Context, userID int64) (domain.NotificationSettings, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT user_id, enabled, system_enabled, strategy_enabled, custom_enabled,
		       last_delivery_status, last_delivery_error, last_delivery_at,
		       last_test_message_at, created_at, updated_at
		FROM notification_settings
		WHERE user_id = $1`, userID)
	settings, err := scanNotificationSettings(row)
	if err == nil {
		return settings, nil
	}
	if err == ErrNotFound {
		return defaultNotificationSettings(userID), nil
	}
	return domain.NotificationSettings{}, err
}

func (r *TimescaleRepository) UpsertNotificationSettings(ctx context.Context, settings domain.NotificationSettings) (domain.NotificationSettings, error) {
	row := r.db.QueryRowContext(ctx, `
		INSERT INTO notification_settings (
			user_id, enabled, system_enabled, strategy_enabled, custom_enabled, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, NOW(), NOW())
		ON CONFLICT (user_id) DO UPDATE SET
			enabled = EXCLUDED.enabled,
			system_enabled = EXCLUDED.system_enabled,
			strategy_enabled = EXCLUDED.strategy_enabled,
			custom_enabled = EXCLUDED.custom_enabled,
			updated_at = NOW()
		RETURNING user_id, enabled, system_enabled, strategy_enabled, custom_enabled,
		          last_delivery_status, last_delivery_error, last_delivery_at,
		          last_test_message_at, created_at, updated_at`,
		settings.UserID, settings.Enabled, settings.SystemEnabled, settings.StrategyEnabled, settings.CustomEnabled)
	return scanNotificationSettings(row)
}

func (r *TimescaleRepository) GetNotificationChannel(ctx context.Context, userID int64, channel string) (domain.NotificationChannel, error) {
	channel = normalizeNotificationChannel(channel)
	row := r.db.QueryRowContext(ctx, `
		SELECT id, user_id, channel, status, target_id, target_type, target_label,
		       bind_code_hash, bind_code_expires_at, bound_at, revoked_at,
		       last_delivery_status, last_delivery_error, last_delivery_at,
		       created_at, updated_at
		FROM notification_channels
		WHERE user_id = $1 AND channel = $2`, userID, channel)
	ch, err := scanNotificationChannel(row)
	if err == nil {
		return ch, nil
	}
	if err == ErrNotFound {
		return defaultNotificationChannel(userID, channel), nil
	}
	return domain.NotificationChannel{}, err
}

func (r *TimescaleRepository) FindNotificationChannelByBindCodeHash(ctx context.Context, codeHash string, at time.Time) (domain.NotificationChannel, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, user_id, channel, status, target_id, target_type, target_label,
		       bind_code_hash, bind_code_expires_at, bound_at, revoked_at,
		       last_delivery_status, last_delivery_error, last_delivery_at,
		       created_at, updated_at
		FROM notification_channels
		WHERE bind_code_hash = $1
		  AND bind_code_expires_at > $2
		  AND status IN ($3, $4)
		ORDER BY bind_code_expires_at DESC
		LIMIT 1`, codeHash, at.UTC(), domain.NotificationChannelStatusPending, domain.NotificationChannelStatusBound)
	return scanNotificationChannel(row)
}

func (r *TimescaleRepository) UpsertNotificationBindCode(ctx context.Context, userID int64, channel string, codeHash string, expiresAt time.Time) (domain.NotificationChannel, error) {
	channel = normalizeNotificationChannel(channel)
	row := r.db.QueryRowContext(ctx, `
		INSERT INTO notification_channels (
			user_id, channel, status, bind_code_hash, bind_code_expires_at, revoked_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, NULL, NOW(), NOW())
		ON CONFLICT (user_id, channel) DO UPDATE SET
			status = CASE
				WHEN notification_channels.status = 'bound'
				     AND COALESCE(notification_channels.target_id, '') <> ''
				THEN notification_channels.status
				ELSE EXCLUDED.status
			END,
			bind_code_hash = EXCLUDED.bind_code_hash,
			bind_code_expires_at = EXCLUDED.bind_code_expires_at,
			revoked_at = NULL,
			updated_at = NOW()
		RETURNING id, user_id, channel, status, target_id, target_type, target_label,
		          bind_code_hash, bind_code_expires_at, bound_at, revoked_at,
		          last_delivery_status, last_delivery_error, last_delivery_at,
		          created_at, updated_at`,
		userID, channel, domain.NotificationChannelStatusPending, codeHash, expiresAt.UTC())
	return scanNotificationChannel(row)
}

func (r *TimescaleRepository) BindNotificationChannel(ctx context.Context, userID int64, channel string, targetID string, targetType string, targetLabel string, now time.Time) (domain.NotificationChannel, error) {
	channel = normalizeNotificationChannel(channel)
	row := r.db.QueryRowContext(ctx, `
		INSERT INTO notification_channels (
			user_id, channel, status, target_id, target_type, target_label,
			bind_code_hash, bind_code_expires_at, bound_at, revoked_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, NULL, NULL, $7, NULL, NOW(), NOW())
		ON CONFLICT (user_id, channel) DO UPDATE SET
			status = EXCLUDED.status,
			target_id = EXCLUDED.target_id,
			target_type = EXCLUDED.target_type,
			target_label = EXCLUDED.target_label,
			bind_code_hash = NULL,
			bind_code_expires_at = NULL,
			bound_at = EXCLUDED.bound_at,
			revoked_at = NULL,
			updated_at = NOW()
		RETURNING id, user_id, channel, status, target_id, target_type, target_label,
		          bind_code_hash, bind_code_expires_at, bound_at, revoked_at,
		          last_delivery_status, last_delivery_error, last_delivery_at,
		          created_at, updated_at`,
		userID, channel, domain.NotificationChannelStatusBound, targetID, targetType, targetLabel, now.UTC())
	return scanNotificationChannel(row)
}

func (r *TimescaleRepository) RevokeNotificationChannel(ctx context.Context, userID int64, channel string, now time.Time) error {
	channel = normalizeNotificationChannel(channel)
	_, err := r.sqlExec.ExecContext(ctx, `
		INSERT INTO notification_channels (
			user_id, channel, status, target_id, target_type, target_label,
			bind_code_hash, bind_code_expires_at, revoked_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, NULL, NULL, NULL, NULL, NULL, $4, NOW(), NOW())
		ON CONFLICT (user_id, channel) DO UPDATE SET
			status = EXCLUDED.status,
			target_id = NULL,
			target_type = NULL,
			target_label = NULL,
			bind_code_hash = NULL,
			bind_code_expires_at = NULL,
			revoked_at = EXCLUDED.revoked_at,
			updated_at = NOW()`,
		userID, channel, domain.NotificationChannelStatusRevoked, now.UTC())
	return err
}

func (r *TimescaleRepository) UpdateNotificationDeliveryStatus(ctx context.Context, userID int64, channel string, statusText string, errText string, at time.Time) error {
	channel = normalizeNotificationChannel(channel)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if _, err = tx.ExecContext(ctx, `
		INSERT INTO notification_settings (
			user_id, enabled, system_enabled, strategy_enabled, custom_enabled,
			last_delivery_status, last_delivery_error, last_delivery_at, created_at, updated_at
		)
		VALUES ($1, TRUE, TRUE, TRUE, TRUE, $2, $3, $4, NOW(), NOW())
		ON CONFLICT (user_id) DO UPDATE SET
			last_delivery_status = EXCLUDED.last_delivery_status,
			last_delivery_error = EXCLUDED.last_delivery_error,
			last_delivery_at = EXCLUDED.last_delivery_at,
			updated_at = NOW()`,
		userID, statusText, errText, at.UTC()); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `
		INSERT INTO notification_channels (
			user_id, channel, status, last_delivery_status, last_delivery_error,
			last_delivery_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW())
		ON CONFLICT (user_id, channel) DO UPDATE SET
			last_delivery_status = EXCLUDED.last_delivery_status,
			last_delivery_error = EXCLUDED.last_delivery_error,
			last_delivery_at = EXCLUDED.last_delivery_at,
			updated_at = NOW()`,
		userID, channel, domain.NotificationChannelStatusUnbound, statusText, errText, at.UTC()); err != nil {
		return err
	}
	err = tx.Commit()
	return err
}

func (r *TimescaleRepository) GetNotificationPlan(ctx context.Context, planCode string) (domain.NotificationPlan, error) {
	planCode = strings.TrimSpace(planCode)
	if planCode == "" {
		planCode = "free"
	}
	plan, err := r.getNotificationPlan(ctx, planCode)
	if err == nil {
		return plan, nil
	}
	if err != ErrNotFound || planCode == "free" {
		if err == ErrNotFound && planCode == "free" {
			return domain.NotificationPlan{PlanCode: "free"}, nil
		}
		return domain.NotificationPlan{}, err
	}
	plan, err = r.getNotificationPlan(ctx, "free")
	if err == ErrNotFound {
		return domain.NotificationPlan{PlanCode: "free"}, nil
	}
	return plan, err
}

func (r *TimescaleRepository) getNotificationPlan(ctx context.Context, planCode string) (domain.NotificationPlan, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT plan_code, notification_enabled, allow_system, allow_strategy, allow_custom,
		       custom_rate_limit_per_minute, custom_rate_limit_burst, updated_at
		FROM notification_plans
		WHERE plan_code = $1`, planCode)
	var plan domain.NotificationPlan
	if err := row.Scan(
		&plan.PlanCode,
		&plan.NotificationEnabled,
		&plan.AllowSystem,
		&plan.AllowStrategy,
		&plan.AllowCustom,
		&plan.CustomRateLimitPerMinute,
		&plan.CustomRateLimitBurst,
		&plan.UpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.NotificationPlan{}, ErrNotFound
		}
		return domain.NotificationPlan{}, err
	}
	return plan, nil
}

func normalizeNotificationChannel(channel string) string {
	channel = strings.ToLower(strings.TrimSpace(channel))
	if channel == "" {
		return domain.NotificationChannelTelegram
	}
	return channel
}

func scanNotificationSettings(s interface{ Scan(...any) error }) (domain.NotificationSettings, error) {
	var settings domain.NotificationSettings
	var lastStatus, lastErr sql.NullString
	var lastAt, lastTestAt sql.NullTime
	if err := s.Scan(
		&settings.UserID,
		&settings.Enabled,
		&settings.SystemEnabled,
		&settings.StrategyEnabled,
		&settings.CustomEnabled,
		&lastStatus,
		&lastErr,
		&lastAt,
		&lastTestAt,
		&settings.CreatedAt,
		&settings.UpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.NotificationSettings{}, ErrNotFound
		}
		return domain.NotificationSettings{}, err
	}
	settings.LastDeliveryStatus = nullString(lastStatus)
	settings.LastDeliveryError = nullString(lastErr)
	settings.LastDeliveryAt = nullTimePtr(lastAt)
	settings.LastTestMessageAt = nullTimePtr(lastTestAt)
	return settings, nil
}

func scanNotificationChannel(s interface{ Scan(...any) error }) (domain.NotificationChannel, error) {
	var ch domain.NotificationChannel
	var targetID, targetType, targetLabel, codeHash sql.NullString
	var lastStatus, lastErr sql.NullString
	var codeExpires, boundAt, revokedAt, lastAt sql.NullTime
	if err := s.Scan(
		&ch.ID,
		&ch.UserID,
		&ch.Channel,
		&ch.Status,
		&targetID,
		&targetType,
		&targetLabel,
		&codeHash,
		&codeExpires,
		&boundAt,
		&revokedAt,
		&lastStatus,
		&lastErr,
		&lastAt,
		&ch.CreatedAt,
		&ch.UpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return domain.NotificationChannel{}, ErrNotFound
		}
		return domain.NotificationChannel{}, err
	}
	ch.TargetID = nullString(targetID)
	ch.TargetType = nullString(targetType)
	ch.TargetLabel = nullString(targetLabel)
	ch.BindCodeHash = nullString(codeHash)
	ch.BindCodeExpiresAt = nullTimePtr(codeExpires)
	ch.BoundAt = nullTimePtr(boundAt)
	ch.RevokedAt = nullTimePtr(revokedAt)
	ch.LastDeliveryStatus = nullString(lastStatus)
	ch.LastDeliveryError = nullString(lastErr)
	ch.LastDeliveryAt = nullTimePtr(lastAt)
	return ch, nil
}

func nullString(v sql.NullString) string {
	if v.Valid {
		return v.String
	}
	return ""
}

func nullTimePtr(v sql.NullTime) *time.Time {
	if !v.Valid {
		return nil
	}
	t := v.Time
	return &t
}
