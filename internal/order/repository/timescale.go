package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "github.com/lib/pq"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/order/lifecycle"
	"github.com/hushine-tech/golang-lib/middleware/sqlmiddleware"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

// TimescaleRepository implements Repository backed by TimescaleDB.
type TimescaleRepository struct {
	db      *sql.DB
	sqlExec *sqlmiddleware.Middleware
}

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

	repo := &TimescaleRepository{db: db, sqlExec: sqlmiddleware.New(db, logger)}
	if err := repo.runMigrations(); err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	return repo, nil
}

func nullableExecutionMarkJSON(mark *lifecycle.ExecutionMark) any {
	if mark == nil || lifecycle.ValidateExecutionMark(*mark) != nil {
		return nil
	}
	body, err := json.Marshal(mark)
	if err != nil {
		return nil
	}
	return string(body)
}

func validStoredExecutionMark(encoded sql.NullString) (*lifecycle.ExecutionMark, bool) {
	if !encoded.Valid || strings.TrimSpace(encoded.String) == "" || encoded.String == "null" {
		return nil, true
	}
	var mark lifecycle.ExecutionMark
	if err := json.Unmarshal([]byte(encoded.String), &mark); err != nil || lifecycle.ValidateExecutionMark(mark) != nil {
		return nil, false
	}
	return &mark, true
}

func executionMarksEqual(left, right *lifecycle.ExecutionMark) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return left.PriceDecimal == right.PriceDecimal && left.Source == right.Source &&
		left.ObservedAt.Equal(right.ObservedAt) && left.ReceivedAt.Equal(right.ReceivedAt)
}

func assignExecutionMark(fill *OrderFill, encoded sql.NullString) error {
	if !encoded.Valid || strings.TrimSpace(encoded.String) == "" || encoded.String == "null" {
		fill.ExecutionMark = nil
		return nil
	}
	var mark lifecycle.ExecutionMark
	if err := json.Unmarshal([]byte(encoded.String), &mark); err != nil {
		return err
	}
	if err := lifecycle.ValidateExecutionMark(mark); err != nil {
		return err
	}
	fill.ExecutionMark = &mark
	return nil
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

func resolveMigrationsDir() (string, error) {
	if d := strings.TrimSpace(os.Getenv("ORDER_MIGRATIONS")); d != "" {
		return d, nil
	}
	rel := filepath.Join("internal", "order", "storage", "migrations")
	if _, err := os.Stat(rel); err == nil {
		return rel, nil
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("migrations: getwd: %w", err)
	}
	for {
		candidate := filepath.Join(dir, "internal", "order", "storage", "migrations")
		if st, err := os.Stat(candidate); err == nil && st.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("migrations: cannot find internal/order/storage/migrations (set ORDER_MIGRATIONS)")
		}
		dir = parent
	}
}

// Close releases the database connection pool.
func (r *TimescaleRepository) Close() error {
	return r.db.Close()
}

const (
	orderSideBuy  int16 = 1
	orderSideSell int16 = 2

	orderTypeMarket int16 = 1
	orderTypeLimit  int16 = 2

	intentStatusRequested int16 = 1
	intentStatusRejected  int16 = 2

	attemptStatusPending        int16 = 1
	attemptStatusFailed         int16 = 2
	attemptStatusAccepted       int16 = 3
	attemptStatusUnknown        int16 = 4
	attemptStatusRecovering     int16 = 5
	attemptStatusRecovered      int16 = 6
	attemptStatusRecoveryFailed int16 = 7
	attemptStatusRiskRejected   int16 = 8

	orderStatusNew             int16 = 1
	orderStatusPartiallyFilled int16 = 2
	orderStatusFilled          int16 = 3
	orderStatusCanceled        int16 = 4
	orderStatusFailed          int16 = 5
	orderStatusExpired         int16 = 6

	fillStatusFilled     int16 = 1
	fillStatusFeeMissing int16 = 2
)

func (r *TimescaleRepository) UpsertOrderIntent(ctx context.Context, intent OrderIntent) error {
	sideCode, err := orderSideCode(intent.Side)
	if err != nil {
		return err
	}
	positionSide, err := domain.FuturesPositionSideToSmallInt(intent.PositionSide)
	if err != nil {
		return err
	}
	orderType := int16(intent.OrderType)
	if orderType == 0 {
		orderType = orderTypeMarket
	}
	statusCode := intentStatusCode(intent.Status)
	decimalBinds, err := orderIntentDecimalBinds(intent)
	if err != nil {
		return err
	}
	_, err = r.sqlExec.ExecContext(ctx, `
		INSERT INTO order_intents (
			intent_id, time, updated_at, portfolio_id, venue_id, user_id, strategy_id, session_id,
			environment, exchange, market, symbol, side, position_side, order_type,
			requested_qty, requested_price, post_only, good_till_date, reduce_only,
			status, reject_code, reject_message
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)
		ON CONFLICT (intent_id) DO UPDATE SET
			updated_at = EXCLUDED.updated_at,
			portfolio_id = EXCLUDED.portfolio_id,
			venue_id = EXCLUDED.venue_id,
			user_id = EXCLUDED.user_id,
			strategy_id = EXCLUDED.strategy_id,
			session_id = EXCLUDED.session_id,
			environment = EXCLUDED.environment,
			exchange = EXCLUDED.exchange,
			market = EXCLUDED.market,
			symbol = EXCLUDED.symbol,
			side = EXCLUDED.side,
			position_side = EXCLUDED.position_side,
			order_type = EXCLUDED.order_type,
			requested_qty = EXCLUDED.requested_qty,
			requested_price = EXCLUDED.requested_price,
			post_only = EXCLUDED.post_only,
			good_till_date = EXCLUDED.good_till_date,
			reduce_only = EXCLUDED.reduce_only,
			status = EXCLUDED.status,
			reject_code = EXCLUDED.reject_code,
			reject_message = EXCLUDED.reject_message`,
		intent.IntentID, intent.Time, intent.Time, intent.PortfolioID, intent.VenueID, intent.UserID, nullableInt64(intent.StrategyID),
		nullableString(intent.SessionID), int16(intent.Environment), int16(intent.Exchange), int16(intent.Market),
		intent.Symbol, sideCode, positionSide, orderType,
		decimalBinds[0], decimalBinds[1], intent.PostOnly, nullableTimePtr(intent.GoodTillDate), intent.ReduceOnly, statusCode,
		intent.RejectCode, intent.RejectMessage,
	)
	return err
}

func (r *TimescaleRepository) CreateOrderAttempt(ctx context.Context, attempt OrderAttempt) error {
	decimalBinds, err := orderAttemptDecimalBinds(attempt)
	if err != nil {
		return err
	}
	_, err = r.sqlExec.ExecContext(ctx, `
			INSERT INTO order_attempts (
				attempt_id, intent_id, time, updated_at, mark_price, client_order_id, status,
				error_message, exchange_order_id, recovery_error, post_only, good_till_date,
				reduce_only, risk_status, risk_reasons_json, recovery_started_at,
				next_recovery_at, recovery_deadline_at, recovery_attempts
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::jsonb,$16,$17,$18,$19)`,
		attempt.AttemptID, attempt.IntentID, attempt.Time, attempt.Time,
		decimalBinds[2], nullableString(attempt.ClientOrderID),
		attemptStatusCode(attempt.Status), attempt.ErrorMessage,
		nullableString(attempt.ExchangeOrderID), attempt.RecoveryError,
		attempt.PostOnly, nullableTimePtr(attempt.GoodTillDate), attempt.ReduceOnly,
		attempt.RiskStatus, riskReasonsJSON(attempt.RiskReasonsJSON), nullableTimePtr(attempt.RecoveryStartedAt),
		nullableTimePtr(attempt.NextRecoveryAt), nullableTimePtr(attempt.RecoveryDeadlineAt), attempt.RecoveryAttempts,
	)
	return err
}

func (r *TimescaleRepository) FinalizeOrderAttempt(ctx context.Context, attempt OrderAttempt, order *Order, fills []OrderFill) error {
	var orderDecimalValues []any
	var err error
	if order != nil {
		orderDecimalValues, err = orderDecimalBinds(*order)
		if err != nil {
			return fmt.Errorf("order exact decimals: %w", err)
		}
	}
	fillDecimalValues := make([][]any, len(fills))
	for index, fill := range fills {
		fillDecimalValues[index], err = orderFillDecimalBinds(fill)
		if err != nil {
			return fmt.Errorf("fill %d exact decimals: %w", index, err)
		}
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin finalize attempt: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	if _, err = tx.ExecContext(ctx, `
			UPDATE order_attempts
			SET updated_at = $2,
			    status = $3,
			    error_message = $4,
			    client_order_id = $5,
			    recovery_error = $6,
			    exchange_order_id = $7,
			    post_only = $8,
			    good_till_date = $9,
			    reduce_only = $10,
			    risk_status = $11,
			    risk_reasons_json = $12::jsonb,
			    recovery_started_at = $13,
			    next_recovery_at = $14,
			    recovery_deadline_at = $15,
			    recovery_attempts = $16
			WHERE attempt_id = $1`,
		attempt.AttemptID, attempt.Time, attemptStatusCode(attempt.Status), attempt.ErrorMessage,
		nullableString(attempt.ClientOrderID), attempt.RecoveryError,
		nullableString(attempt.ExchangeOrderID),
		attempt.PostOnly, nullableTimePtr(attempt.GoodTillDate), attempt.ReduceOnly,
		attempt.RiskStatus, riskReasonsJSON(attempt.RiskReasonsJSON),
		nullableTimePtr(attempt.RecoveryStartedAt), nullableTimePtr(attempt.NextRecoveryAt),
		nullableTimePtr(attempt.RecoveryDeadlineAt), attempt.RecoveryAttempts,
	); err != nil {
		return fmt.Errorf("update order_attempts: %w", err)
	}

	if order != nil {
		if _, err = tx.ExecContext(ctx, `
				INSERT INTO orders (
					order_id, exchange_order_id, attempt_id, intent_id, time, updated_at,
					client_order_id, orig_qty, executed_qty, remaining_qty, avg_price, price,
					cumulative_quote_qty,
					post_only, good_till_date, reduce_only, status, error_message,
					recovery_status, recovery_started_at, next_check_at, recovery_deadline_at,
					last_recovery_error, force_closed_at
				) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24)
				ON CONFLICT (order_id) DO UPDATE SET
					updated_at = EXCLUDED.updated_at,
					exchange_order_id = EXCLUDED.exchange_order_id,
					client_order_id = EXCLUDED.client_order_id,
					executed_qty = EXCLUDED.executed_qty,
					remaining_qty = EXCLUDED.remaining_qty,
						avg_price = EXCLUDED.avg_price,
						price = EXCLUDED.price,
						cumulative_quote_qty = EXCLUDED.cumulative_quote_qty,
					post_only = EXCLUDED.post_only,
					good_till_date = EXCLUDED.good_till_date,
					reduce_only = EXCLUDED.reduce_only,
					status = EXCLUDED.status,
					error_message = EXCLUDED.error_message,
					recovery_status = EXCLUDED.recovery_status,
					recovery_started_at = EXCLUDED.recovery_started_at,
					next_check_at = EXCLUDED.next_check_at,
					recovery_deadline_at = EXCLUDED.recovery_deadline_at,
					last_recovery_error = EXCLUDED.last_recovery_error,
					force_closed_at = EXCLUDED.force_closed_at`,
			order.OrderID, nullableString(order.ExchangeOrderID), order.AttemptID, order.IntentID,
			order.Time, order.Time, nullableString(order.ClientOrderID),
			orderDecimalValues[0], orderDecimalValues[1], orderDecimalValues[2], orderDecimalValues[3],
			orderDecimalValues[4], orderDecimalValues[5], order.PostOnly, nullableTimePtr(order.GoodTillDate), order.ReduceOnly,
			orderStatusCode(order.Status), order.ErrorMessage,
			order.RecoveryStatus, nullableTimePtr(order.RecoveryStartedAt), nullableTimePtr(order.NextCheckAt),
			nullableTimePtr(order.RecoveryDeadlineAt), order.LastRecoveryError, nullableTimePtr(order.ForceClosedAt),
		); err != nil {
			return fmt.Errorf("upsert orders: %w", err)
		}
	}

	for index, fill := range fills {
		fills[index].ExecutionMark = firstValidExecutionMark(nil, fill.ExecutionMark)
		executionMarkJSON := nullableExecutionMarkJSON(fills[index].ExecutionMark)
		tradeID := strings.TrimSpace(fill.ExchangeTradeID)
		exchangeOrderID := strings.TrimSpace(fill.ExchangeOrderID)
		if tradeID == "" || strings.HasPrefix(tradeID, "-") {
			return fmt.Errorf("fill exchange_trade_id must be non-empty and non-negative")
		}
		if exchangeOrderID == "" {
			return fmt.Errorf("fill exchange_order_id is required")
		}
		identityResult, identityErr := tx.ExecContext(ctx, `
			INSERT INTO order_fill_identities (
				venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id,
				fill_id, order_id, first_seen_at, last_seen_at
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
			ON CONFLICT (venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id)
			DO NOTHING`,
			fill.VenueID, fill.Exchange, fill.Market, strings.ToUpper(strings.TrimSpace(fill.Symbol)),
			exchangeOrderID, tradeID, fill.FillID, fill.OrderID, fill.Time,
		)
		if identityErr != nil {
			return fmt.Errorf("insert order_fill_identities: %w", identityErr)
		}
		affected, rowsErr := identityResult.RowsAffected()
		if rowsErr != nil {
			return fmt.Errorf("read order fill identity insert result: %w", rowsErr)
		}
		if affected == 0 {
			canonical, canonicalErr := canonicalOrderFillExecutionMarkTx(ctx, tx, fills[index])
			if canonicalErr != nil {
				return canonicalErr
			}
			fills[index].ExecutionMark = canonical
			continue
		}
		if _, err = tx.ExecContext(ctx, `
				INSERT INTO order_fills (
					time, fill_id, exchange_trade_id, order_id, exchange_order_id, attempt_id, intent_id,
					qty, fill_price, fee, fee_asset, quote_qty, quote_qty_unresolved, status, execution_mark
				) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,false,$13,$14::jsonb)`,
			fill.Time, fill.FillID, nullableString(fill.ExchangeTradeID), fill.OrderID,
			nullableString(fill.ExchangeOrderID), fill.AttemptID, fill.IntentID,
			fillDecimalValues[index][0], fillDecimalValues[index][1], fillDecimalValues[index][2],
			fill.FeeAsset, fillDecimalValues[index][3], fillStatusCode(fill.Status), executionMarkJSON,
		); err != nil {
			return fmt.Errorf("insert order_fills: %w", err)
		}
	}

	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit finalize attempt: %w", err)
	}
	return nil
}

func canonicalOrderFillExecutionMarkTx(ctx context.Context, tx *sql.Tx, fill OrderFill) (*lifecycle.ExecutionMark, error) {
	var stored sql.NullString
	err := tx.QueryRowContext(ctx, `
		SELECT persisted.execution_mark::text
		FROM order_fill_identities AS identity
		JOIN order_fills AS persisted
		  ON persisted.fill_id=identity.fill_id AND persisted.order_id=identity.order_id
		WHERE identity.venue_id=$1 AND identity.exchange=$2 AND identity.market=$3 AND identity.symbol=$4
		  AND identity.exchange_order_id=$5 AND identity.exchange_trade_id=$6
		FOR UPDATE OF persisted`,
		fill.VenueID, fill.Exchange, fill.Market, strings.ToUpper(strings.TrimSpace(fill.Symbol)),
		strings.TrimSpace(fill.ExchangeOrderID), strings.TrimSpace(fill.ExchangeTradeID),
	).Scan(&stored)
	if err != nil {
		return nil, fmt.Errorf("read canonical order fill execution mark: %w", err)
	}
	existing, storedValid := validStoredExecutionMark(stored)
	chosen := firstValidExecutionMark(existing, fill.ExecutionMark)
	if storedValid && executionMarksEqual(existing, chosen) {
		return chosen, nil
	}
	encoded := nullableExecutionMarkJSON(chosen)
	result, err := tx.ExecContext(ctx, `
		UPDATE order_fills AS persisted
		SET execution_mark=$7::jsonb
		FROM order_fill_identities AS identity
		WHERE identity.venue_id=$1 AND identity.exchange=$2 AND identity.market=$3 AND identity.symbol=$4
		  AND identity.exchange_order_id=$5 AND identity.exchange_trade_id=$6
		  AND persisted.fill_id=identity.fill_id AND persisted.order_id=identity.order_id`,
		fill.VenueID, fill.Exchange, fill.Market, strings.ToUpper(strings.TrimSpace(fill.Symbol)),
		strings.TrimSpace(fill.ExchangeOrderID), strings.TrimSpace(fill.ExchangeTradeID), encoded,
	)
	if err != nil {
		return nil, fmt.Errorf("persist canonical order fill execution mark: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("read canonical order fill update result: %w", err)
	}
	if affected != 1 {
		return nil, fmt.Errorf("persist canonical order fill execution mark: updated %d rows, want 1", affected)
	}
	return chosen, nil
}

func (r *TimescaleRepository) FinalizeRiskRejectedAttempt(ctx context.Context, intent OrderIntent, attempt OrderAttempt) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin finalize risk rejected attempt: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	if _, err = tx.ExecContext(ctx, `
			UPDATE order_intents
			SET updated_at = $2,
			    status = $3,
			    reject_code = $4,
			    reject_message = $5,
			    post_only = $6,
			    good_till_date = $7,
			    reduce_only = $8
			WHERE intent_id = $1`,
		intent.IntentID, attempt.Time, intentStatusCode(intent.Status), intent.RejectCode, intent.RejectMessage,
		intent.PostOnly, nullableTimePtr(intent.GoodTillDate), intent.ReduceOnly,
	); err != nil {
		return fmt.Errorf("update risk rejected order_intents: %w", err)
	}

	if _, err = tx.ExecContext(ctx, `
			UPDATE order_attempts
			SET updated_at = $2,
			    status = $3,
			    error_message = $4,
			    client_order_id = $5,
			    recovery_error = $6,
			    exchange_order_id = $7,
			    post_only = $8,
			    good_till_date = $9,
			    reduce_only = $10,
			    risk_status = $11,
			    risk_reasons_json = $12::jsonb
			WHERE attempt_id = $1`,
		attempt.AttemptID, attempt.Time, attemptStatusCode(attempt.Status), attempt.ErrorMessage,
		nullableString(attempt.ClientOrderID), attempt.RecoveryError,
		nullableString(attempt.ExchangeOrderID),
		attempt.PostOnly, nullableTimePtr(attempt.GoodTillDate), attempt.ReduceOnly,
		attempt.RiskStatus, riskReasonsJSON(attempt.RiskReasonsJSON),
	); err != nil {
		return fmt.Errorf("update risk rejected order_attempts: %w", err)
	}

	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit finalize risk rejected attempt: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) FindOrderAttempt(ctx context.Context, userID, portfolioID int64, intentID, attemptID, clientOrderID string) (OrderAttempt, error) {
	base := `
		SELECT a.time, a.attempt_id, a.intent_id, i.portfolio_id, i.venue_id, i.user_id,
		       i.symbol, i.side, i.requested_qty::text, i.requested_price::text,
		       COALESCE(a.mark_price::text, '0'), a.status, a.error_message,
		       COALESCE(i.strategy_id, 0), COALESCE(i.session_id, ''),
		       COALESCE(a.client_order_id, ''), COALESCE(a.recovery_error, ''),
		       COALESCE(o.order_id, ''), COALESCE(a.exchange_order_id, ''),
		       i.environment, i.exchange, i.market, i.position_side, i.order_type,
		       a.post_only, a.good_till_date, a.reduce_only, a.risk_status, a.risk_reasons_json::text,
		       a.recovery_started_at, a.next_recovery_at, a.recovery_deadline_at, a.recovery_attempts
		FROM order_attempts a
		JOIN order_intents i ON i.intent_id = a.intent_id
		LEFT JOIN orders o ON o.attempt_id = a.attempt_id
		WHERE i.portfolio_id = $1`
	args := []any{portfolioID}
	if userID > 0 {
		args = append(args, userID)
		base += fmt.Sprintf(" AND i.user_id = $%d", len(args))
	}
	if strings.TrimSpace(attemptID) != "" {
		args = append(args, attemptID)
		base += fmt.Sprintf(" AND a.attempt_id = $%d", len(args))
	} else if strings.TrimSpace(clientOrderID) != "" {
		args = append(args, clientOrderID)
		base += fmt.Sprintf(" AND a.client_order_id = $%d", len(args))
	} else if strings.TrimSpace(intentID) != "" {
		args = append(args, intentID)
		base += fmt.Sprintf(" AND a.intent_id = $%d", len(args))
	} else {
		return OrderAttempt{}, fmt.Errorf("intent_id, attempt_id, or client_order_id is required")
	}
	base += " ORDER BY a.time DESC LIMIT 1"

	var item OrderAttempt
	var sideCode, statusCode, env, exchange, market, positionSide, orderType int16
	var goodTillDate, recoveryStartedAt, nextRecoveryAt, recoveryDeadlineAt sql.NullTime
	var requestedQtyDecimal, markPriceDecimal string
	var requestedPriceDecimal sql.NullString
	err := r.db.QueryRowContext(ctx, base, args...).Scan(
		&item.Time, &item.AttemptID, &item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID, &item.Symbol, &sideCode,
		&requestedQtyDecimal, &requestedPriceDecimal, &markPriceDecimal, &statusCode, &item.ErrorMessage,
		&item.StrategyID, &item.SessionID, &item.ClientOrderID, &item.RecoveryError, &item.OrderID, &item.ExchangeOrderID,
		&env, &exchange, &market, &positionSide, &orderType,
		&item.PostOnly, &goodTillDate, &item.ReduceOnly, &item.RiskStatus, &item.RiskReasonsJSON,
		&recoveryStartedAt, &nextRecoveryAt, &recoveryDeadlineAt, &item.RecoveryAttempts,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return OrderAttempt{}, ErrNotFound
	}
	if err != nil {
		return OrderAttempt{}, fmt.Errorf("find order attempt: %w", err)
	}
	if err := assignAttemptDecimals(&item, requestedQtyDecimal, requestedPriceDecimal, markPriceDecimal); err != nil {
		return OrderAttempt{}, fmt.Errorf("find order attempt decimals: %w", err)
	}
	item.Side = orderSideText(sideCode)
	item.Status = attemptStatusText(statusCode)
	item.Environment = int32(env)
	item.Exchange = int32(exchange)
	item.Market = int32(market)
	item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
	if err != nil {
		return OrderAttempt{}, err
	}
	item.OrderType = int32(orderType)
	item.GoodTillDate = timePtrFromNull(goodTillDate)
	item.RecoveryStartedAt = timePtrFromNull(recoveryStartedAt)
	item.NextRecoveryAt = timePtrFromNull(nextRecoveryAt)
	item.RecoveryDeadlineAt = timePtrFromNull(recoveryDeadlineAt)
	return item, nil
}

func (r *TimescaleRepository) ListDueRecoveringAttempts(ctx context.Context, now time.Time, limit int) ([]OrderAttempt, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT a.time, a.attempt_id, a.intent_id, i.portfolio_id, i.venue_id, i.user_id,
		       i.symbol, i.side, i.requested_qty::text, i.requested_price::text,
		       COALESCE(a.mark_price::text, '0'), a.status, a.error_message,
		       COALESCE(i.strategy_id, 0), COALESCE(i.session_id, ''),
		       COALESCE(a.client_order_id, ''), COALESCE(a.recovery_error, ''),
		       COALESCE(a.exchange_order_id, ''), i.environment, i.exchange, i.market,
		       i.position_side, i.order_type, a.post_only, a.good_till_date, a.reduce_only,
		       a.risk_status, a.risk_reasons_json::text, a.recovery_started_at,
		       a.next_recovery_at, a.recovery_deadline_at, a.recovery_attempts
		FROM order_attempts a
		JOIN order_intents i ON i.intent_id = a.intent_id
		LEFT JOIN orders o ON o.attempt_id = a.attempt_id
		WHERE a.status = $1
		  AND o.order_id IS NULL
		  AND (
		       a.next_recovery_at IS NULL OR a.next_recovery_at <= $2 OR
		       (a.recovery_deadline_at IS NOT NULL AND a.recovery_deadline_at <= $2)
		  )
		ORDER BY COALESCE(a.next_recovery_at, a.time), a.attempt_id
		LIMIT $3`, attemptStatusRecovering, now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list due recovering attempts: %w", err)
	}
	defer rows.Close()

	out := make([]OrderAttempt, 0)
	for rows.Next() {
		var item OrderAttempt
		var sideCode, statusCode, env, exchange, market, positionSide, orderType int16
		var goodTillDate, recoveryStartedAt, nextRecoveryAt, recoveryDeadlineAt sql.NullTime
		var requestedQtyDecimal, markPriceDecimal string
		var requestedPriceDecimal sql.NullString
		if err := rows.Scan(
			&item.Time, &item.AttemptID, &item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID,
			&item.Symbol, &sideCode, &requestedQtyDecimal, &requestedPriceDecimal, &markPriceDecimal,
			&statusCode, &item.ErrorMessage, &item.StrategyID, &item.SessionID, &item.ClientOrderID,
			&item.RecoveryError, &item.ExchangeOrderID, &env, &exchange, &market, &positionSide,
			&orderType, &item.PostOnly, &goodTillDate, &item.ReduceOnly, &item.RiskStatus,
			&item.RiskReasonsJSON, &recoveryStartedAt, &nextRecoveryAt, &recoveryDeadlineAt,
			&item.RecoveryAttempts,
		); err != nil {
			return nil, fmt.Errorf("scan due recovering attempt: %w", err)
		}
		if err := assignAttemptDecimals(&item, requestedQtyDecimal, requestedPriceDecimal, markPriceDecimal); err != nil {
			return nil, fmt.Errorf("scan due recovering attempt decimals: %w", err)
		}
		item.Side = orderSideText(sideCode)
		item.Status = attemptStatusText(statusCode)
		item.Environment = int32(env)
		item.Exchange = int32(exchange)
		item.Market = int32(market)
		item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
		if err != nil {
			return nil, err
		}
		item.OrderType = int32(orderType)
		item.GoodTillDate = timePtrFromNull(goodTillDate)
		item.RecoveryStartedAt = timePtrFromNull(recoveryStartedAt)
		item.NextRecoveryAt = timePtrFromNull(nextRecoveryAt)
		item.RecoveryDeadlineAt = timePtrFromNull(recoveryDeadlineAt)
		out = append(out, item)
	}
	return out, rows.Err()
}

func (r *TimescaleRepository) FindOrderByAttempt(ctx context.Context, attemptID string) (Order, error) {
	query := `
			SELECT o.time, o.order_id, COALESCE(o.exchange_order_id, ''), COALESCE(o.client_order_id, ''),
			       o.attempt_id, o.intent_id, i.portfolio_id, i.venue_id, i.user_id,
			       i.symbol, i.side, o.orig_qty::text, o.executed_qty::text, o.remaining_qty::text, o.avg_price::text,
			       o.status, o.error_message, COALESCE(i.strategy_id, 0), i.environment,
			       i.exchange, i.market, i.position_side, COALESCE(i.session_id, ''), o.price::text,
			       o.cumulative_quote_qty::text,
			       o.post_only, o.good_till_date, o.reduce_only, o.recovery_status, o.recovery_started_at,
		       o.next_check_at, o.recovery_deadline_at, o.last_recovery_error, o.force_closed_at
		FROM orders o
		JOIN order_intents i ON i.intent_id = o.intent_id
		WHERE o.attempt_id = $1
		LIMIT 1`
	var item Order
	var sideCode, statusCode, env, exchange, market, positionSide int16
	var goodTillDate, recoveryStartedAt, nextCheckAt, recoveryDeadlineAt, forceClosedAt sql.NullTime
	var origQtyDecimal, executedQtyDecimal, remainingQtyDecimal, avgPriceDecimal string
	var priceDecimal, cumulativeQuoteQtyDecimal sql.NullString
	err := r.db.QueryRowContext(ctx, query, attemptID).Scan(
		&item.Time, &item.OrderID, &item.ExchangeOrderID, &item.ClientOrderID, &item.AttemptID, &item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID,
		&item.Symbol, &sideCode, &origQtyDecimal, &executedQtyDecimal, &remainingQtyDecimal, &avgPriceDecimal, &statusCode, &item.ErrorMessage,
		&item.StrategyID, &env, &exchange, &market, &positionSide, &item.SessionID, &priceDecimal, &cumulativeQuoteQtyDecimal,
		&item.PostOnly, &goodTillDate, &item.ReduceOnly, &item.RecoveryStatus, &recoveryStartedAt,
		&nextCheckAt, &recoveryDeadlineAt, &item.LastRecoveryError, &forceClosedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	if err != nil {
		return Order{}, fmt.Errorf("find order by attempt: %w", err)
	}
	if err := assignOrderDecimals(&item, origQtyDecimal, executedQtyDecimal, remainingQtyDecimal, avgPriceDecimal, priceDecimal, cumulativeQuoteQtyDecimal); err != nil {
		return Order{}, fmt.Errorf("find order exact decimals: %w", err)
	}
	item.Side = orderSideText(sideCode)
	item.Status = orderStatusText(statusCode)
	item.Environment = int32(env)
	item.Exchange = int32(exchange)
	item.Market = int32(market)
	item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
	if err != nil {
		return Order{}, err
	}
	item.GoodTillDate = timePtrFromNull(goodTillDate)
	item.RecoveryStartedAt = timePtrFromNull(recoveryStartedAt)
	item.NextCheckAt = timePtrFromNull(nextCheckAt)
	item.RecoveryDeadlineAt = timePtrFromNull(recoveryDeadlineAt)
	item.ForceClosedAt = timePtrFromNull(forceClosedAt)
	return item, nil
}

func (r *TimescaleRepository) ListOrderFillsByAttempt(ctx context.Context, attemptID string) ([]OrderFill, error) {
	rows, err := r.db.QueryContext(ctx, `
			SELECT f.time, f.fill_id, COALESCE(f.exchange_trade_id, ''), f.order_id, COALESCE(f.exchange_order_id, ''),
			       f.attempt_id, f.intent_id, i.portfolio_id, i.venue_id, i.user_id, i.symbol, i.side,
			       f.qty::text, f.fill_price::text, f.fee::text,
			       COALESCE(f.quote_qty::text, (f.qty * f.fill_price)::text), f.fee_asset,
			       f.status, COALESCE(i.strategy_id, 0),
		       i.environment, i.exchange, i.market, i.position_side, COALESCE(i.session_id, ''), f.execution_mark::text
		FROM order_fills f
		JOIN order_intents i ON i.intent_id = f.intent_id
		WHERE f.attempt_id = $1
		ORDER BY f.time ASC, f.fill_id ASC`, attemptID)
	if err != nil {
		return nil, fmt.Errorf("list order fills by attempt: %w", err)
	}
	defer rows.Close()
	out := []OrderFill{}
	for rows.Next() {
		var item OrderFill
		var sideCode, statusCode, env, exchange, market, positionSide int16
		var qtyDecimal, fillPriceDecimal, feeDecimal, quoteQtyDecimal string
		var executionMarkJSON sql.NullString
		if err := rows.Scan(
			&item.Time, &item.FillID, &item.ExchangeTradeID, &item.OrderID, &item.ExchangeOrderID, &item.AttemptID,
			&item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID, &item.Symbol, &sideCode,
			&qtyDecimal, &fillPriceDecimal, &feeDecimal, &quoteQtyDecimal, &item.FeeAsset,
			&statusCode, &item.StrategyID, &env, &exchange, &market, &positionSide, &item.SessionID, &executionMarkJSON,
		); err != nil {
			return nil, err
		}
		if err := assignFillDecimals(&item, qtyDecimal, fillPriceDecimal, feeDecimal, quoteQtyDecimal); err != nil {
			return nil, fmt.Errorf("scan order fill exact decimals: %w", err)
		}
		if err := assignExecutionMark(&item, executionMarkJSON); err != nil {
			return nil, fmt.Errorf("scan order fill execution mark: %w", err)
		}
		item.Side = orderSideText(sideCode)
		item.Status = fillStatusText(statusCode)
		item.Environment = int32(env)
		item.Exchange = int32(exchange)
		item.Market = int32(market)
		item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func buildScopedWhere(userID, portfolioID, strategyID int64, sessionID string) (string, []any, error) {
	return buildIntentScopedWhere("", userID, portfolioID, strategyID, sessionID)
}

func buildIntentScopedWhere(alias string, userID, portfolioID, strategyID int64, sessionID string) (string, []any, error) {
	if userID <= 0 {
		return "", nil, fmt.Errorf("userID is required")
	}
	prefix := ""
	if strings.TrimSpace(alias) != "" {
		prefix = strings.TrimSpace(alias) + "."
	}
	where := "WHERE " + prefix + "user_id = $1"
	args := []any{userID}
	if sessionID != "" {
		args = append(args, sessionID)
		where += fmt.Sprintf(" AND %ssession_id = $%d", prefix, len(args))
	} else if portfolioID > 0 {
		args = append(args, portfolioID)
		where += fmt.Sprintf(" AND %sportfolio_id = $%d", prefix, len(args))
	}
	if strategyID > 0 {
		args = append(args, strategyID)
		where += fmt.Sprintf(" AND %sstrategy_id = $%d", prefix, len(args))
	}
	return where, args, nil
}

// ancestorFilter is one optional WHERE-clause equality filter (column, value).
type ancestorFilter struct {
	col string
	val string
}

// appendAncestorFilters extends an existing WHERE clause with optional
// ancestor-ID equality filters in a stable order. Each non-empty value adds an
// `AND <col> = $N` predicate; empty values omit the optional filter.
func appendAncestorFilters(where string, args []any, filters []ancestorFilter) (string, []any) {
	for _, f := range filters {
		if f.val == "" {
			continue
		}
		args = append(args, f.val)
		where += fmt.Sprintf(" AND %s = $%d", f.col, len(args))
	}
	return where, args
}

func applyLimitOffset(query string, args []any, limit, offset int) (string, []any) {
	pageArgs := append([]any(nil), args...)
	if limit > 0 {
		pageArgs = append(pageArgs, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(pageArgs))
	}
	if offset > 0 {
		pageArgs = append(pageArgs, offset)
		query += fmt.Sprintf(" OFFSET $%d", len(pageArgs))
	}
	return query, pageArgs
}

func (r *TimescaleRepository) QueryOrderIntentsPaginated(ctx context.Context, userID, portfolioID, strategyID int64, sessionID string, limit, offset int) ([]OrderIntent, int64, error) {
	where, args, err := buildScopedWhere(userID, portfolioID, strategyID, sessionID)
	if err != nil {
		return nil, 0, err
	}
	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM order_intents "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count order_intents: %w", err)
	}
	query := `
		SELECT time, intent_id, portfolio_id, venue_id, user_id, COALESCE(strategy_id, 0),
		       COALESCE(session_id, ''), environment, exchange, market, symbol, side,
		       position_side, order_type, requested_qty::text, requested_price::text,
		       post_only, good_till_date, reduce_only, status, reject_code, reject_message
		FROM order_intents ` + where + " ORDER BY time DESC, intent_id DESC"
	query, pageArgs := applyLimitOffset(query, args, limit, offset)
	rows, err := r.db.QueryContext(ctx, query, pageArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query order_intents: %w", err)
	}
	defer rows.Close()

	out := []OrderIntent{}
	for rows.Next() {
		var item OrderIntent
		var sideCode, statusCode, env, exchange, market, positionSide, orderType int16
		var goodTillDate sql.NullTime
		var requestedQtyDecimal string
		var requestedPriceDecimal sql.NullString
		if err := rows.Scan(
			&item.Time, &item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID, &item.StrategyID,
			&item.SessionID, &env, &exchange, &market, &item.Symbol, &sideCode,
			&positionSide, &orderType, &requestedQtyDecimal, &requestedPriceDecimal,
			&item.PostOnly, &goodTillDate, &item.ReduceOnly, &statusCode, &item.RejectCode, &item.RejectMessage,
		); err != nil {
			return nil, 0, err
		}
		if err := assignIntentDecimals(&item, requestedQtyDecimal, requestedPriceDecimal); err != nil {
			return nil, 0, fmt.Errorf("scan order_intent decimals: %w", err)
		}
		item.Environment = int32(env)
		item.Exchange = int32(exchange)
		item.Market = int32(market)
		item.Side = orderSideText(sideCode)
		item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
		if err != nil {
			return nil, 0, err
		}
		item.OrderType = int32(orderType)
		item.GoodTillDate = timePtrFromNull(goodTillDate)
		item.Status = intentStatusText(statusCode)
		out = append(out, item)
	}
	return out, total, rows.Err()
}

func (r *TimescaleRepository) QueryOrderAttemptsPaginated(ctx context.Context, userID, portfolioID, strategyID int64, sessionID, intentID string, limit, offset int) ([]OrderAttempt, int64, error) {
	where, args, err := buildIntentScopedWhere("i", userID, portfolioID, strategyID, sessionID)
	if err != nil {
		return nil, 0, err
	}
	where, args = appendAncestorFilters(where, args, []ancestorFilter{
		{col: "a.intent_id", val: intentID},
	})
	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM order_attempts a JOIN order_intents i ON i.intent_id = a.intent_id "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count order_attempts: %w", err)
	}
	query := `
		SELECT a.time, a.attempt_id, a.intent_id, i.portfolio_id, i.venue_id, i.user_id, i.symbol, i.side, i.requested_qty::text,
		       i.requested_price::text, COALESCE(a.mark_price::text, '0'), a.status, a.error_message,
		       COALESCE(i.strategy_id, 0), i.environment, i.exchange, i.market, i.position_side, i.order_type,
		       COALESCE(i.session_id, ''), COALESCE(a.client_order_id, ''), COALESCE(a.recovery_error, ''),
		       COALESCE(o.order_id, ''), COALESCE(a.exchange_order_id, ''),
		       a.post_only, a.good_till_date, a.reduce_only, a.risk_status, a.risk_reasons_json::text,
		       a.recovery_started_at, a.next_recovery_at, a.recovery_deadline_at, a.recovery_attempts
		FROM order_attempts a
		JOIN order_intents i ON i.intent_id = a.intent_id
		LEFT JOIN orders o ON o.attempt_id = a.attempt_id ` + where + " ORDER BY a.time DESC"
	query, pageArgs := applyLimitOffset(query, args, limit, offset)
	rows, err := r.db.QueryContext(ctx, query, pageArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query order_attempts: %w", err)
	}
	defer rows.Close()

	out := []OrderAttempt{}
	for rows.Next() {
		var item OrderAttempt
		var sideCode, statusCode, env, exchange, market, positionSide, orderType int16
		var goodTillDate, recoveryStartedAt, nextRecoveryAt, recoveryDeadlineAt sql.NullTime
		var requestedQtyDecimal, markPriceDecimal string
		var requestedPriceDecimal sql.NullString
		if err := rows.Scan(
			&item.Time, &item.AttemptID, &item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID, &item.Symbol, &sideCode,
			&requestedQtyDecimal, &requestedPriceDecimal, &markPriceDecimal, &statusCode, &item.ErrorMessage,
			&item.StrategyID, &env, &exchange, &market, &positionSide, &orderType,
			&item.SessionID, &item.ClientOrderID, &item.RecoveryError, &item.OrderID, &item.ExchangeOrderID,
			&item.PostOnly, &goodTillDate, &item.ReduceOnly, &item.RiskStatus, &item.RiskReasonsJSON,
			&recoveryStartedAt, &nextRecoveryAt, &recoveryDeadlineAt, &item.RecoveryAttempts,
		); err != nil {
			return nil, 0, err
		}
		if err := assignAttemptDecimals(&item, requestedQtyDecimal, requestedPriceDecimal, markPriceDecimal); err != nil {
			return nil, 0, fmt.Errorf("scan order_attempt decimals: %w", err)
		}
		item.Side = orderSideText(sideCode)
		item.Status = attemptStatusText(statusCode)
		item.Environment = int32(env)
		item.Exchange = int32(exchange)
		item.Market = int32(market)
		item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
		if err != nil {
			return nil, 0, err
		}
		item.OrderType = int32(orderType)
		item.GoodTillDate = timePtrFromNull(goodTillDate)
		item.RecoveryStartedAt = timePtrFromNull(recoveryStartedAt)
		item.NextRecoveryAt = timePtrFromNull(nextRecoveryAt)
		item.RecoveryDeadlineAt = timePtrFromNull(recoveryDeadlineAt)
		out = append(out, item)
	}
	return out, total, rows.Err()
}

func (r *TimescaleRepository) QueryOrdersPaginated(ctx context.Context, userID, portfolioID, strategyID int64, sessionID, intentID, attemptID string, limit, offset int) ([]Order, int64, error) {
	where, args, err := buildIntentScopedWhere("i", userID, portfolioID, strategyID, sessionID)
	if err != nil {
		return nil, 0, err
	}
	where, args = appendAncestorFilters(where, args, []ancestorFilter{
		{col: "o.intent_id", val: intentID},
		{col: "o.attempt_id", val: attemptID},
	})
	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders o JOIN order_intents i ON i.intent_id = o.intent_id "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count orders: %w", err)
	}
	query := `
			SELECT o.time, o.order_id, COALESCE(o.exchange_order_id, ''), COALESCE(o.client_order_id, ''),
			       o.attempt_id, o.intent_id, i.portfolio_id, i.venue_id, i.user_id,
			       i.symbol, i.side, o.orig_qty::text, o.executed_qty::text, o.remaining_qty::text, o.avg_price::text,
			       o.status, o.error_message, COALESCE(i.strategy_id, 0), i.environment, i.exchange, i.market,
			       i.position_side, COALESCE(i.session_id, ''), o.price::text, o.cumulative_quote_qty::text,
		       o.post_only, o.good_till_date, o.reduce_only, o.recovery_status, o.recovery_started_at,
		       o.next_check_at, o.recovery_deadline_at, o.last_recovery_error, o.force_closed_at
		FROM orders o
		JOIN order_intents i ON i.intent_id = o.intent_id ` + where + " ORDER BY o.time DESC"
	query, pageArgs := applyLimitOffset(query, args, limit, offset)
	rows, err := r.db.QueryContext(ctx, query, pageArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query orders: %w", err)
	}
	defer rows.Close()

	out := []Order{}
	for rows.Next() {
		var item Order
		var sideCode, statusCode, env, exchange, market, positionSide int16
		var goodTillDate, recoveryStartedAt, nextCheckAt, recoveryDeadlineAt, forceClosedAt sql.NullTime
		var origQtyDecimal, executedQtyDecimal, remainingQtyDecimal, avgPriceDecimal string
		var priceDecimal, cumulativeQuoteQtyDecimal sql.NullString
		if err := rows.Scan(
			&item.Time, &item.OrderID, &item.ExchangeOrderID, &item.ClientOrderID, &item.AttemptID, &item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID,
			&item.Symbol, &sideCode, &origQtyDecimal, &executedQtyDecimal, &remainingQtyDecimal, &avgPriceDecimal,
			&statusCode, &item.ErrorMessage, &item.StrategyID, &env, &exchange, &market, &positionSide, &item.SessionID,
			&priceDecimal, &cumulativeQuoteQtyDecimal,
			&item.PostOnly, &goodTillDate, &item.ReduceOnly, &item.RecoveryStatus, &recoveryStartedAt,
			&nextCheckAt, &recoveryDeadlineAt, &item.LastRecoveryError, &forceClosedAt,
		); err != nil {
			return nil, 0, err
		}
		if err := assignOrderDecimals(&item, origQtyDecimal, executedQtyDecimal, remainingQtyDecimal, avgPriceDecimal, priceDecimal, cumulativeQuoteQtyDecimal); err != nil {
			return nil, 0, fmt.Errorf("scan order exact decimals: %w", err)
		}
		item.Side = orderSideText(sideCode)
		item.Status = orderStatusText(statusCode)
		item.Environment = int32(env)
		item.Exchange = int32(exchange)
		item.Market = int32(market)
		item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
		if err != nil {
			return nil, 0, err
		}
		item.GoodTillDate = timePtrFromNull(goodTillDate)
		item.RecoveryStartedAt = timePtrFromNull(recoveryStartedAt)
		item.NextCheckAt = timePtrFromNull(nextCheckAt)
		item.RecoveryDeadlineAt = timePtrFromNull(recoveryDeadlineAt)
		item.ForceClosedAt = timePtrFromNull(forceClosedAt)
		out = append(out, item)
	}
	return out, total, rows.Err()
}

func (r *TimescaleRepository) QueryOrderFillsPaginated(ctx context.Context, userID, portfolioID, strategyID int64, sessionID, intentID, attemptID, orderID string, limit, offset int) ([]OrderFill, int64, error) {
	where, args, err := buildIntentScopedWhere("i", userID, portfolioID, strategyID, sessionID)
	if err != nil {
		return nil, 0, err
	}
	where, args = appendAncestorFilters(where, args, []ancestorFilter{
		{col: "f.intent_id", val: intentID},
		{col: "f.attempt_id", val: attemptID},
		{col: "f.order_id", val: orderID},
	})
	var total int64
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM order_fills f JOIN order_intents i ON i.intent_id = f.intent_id "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count order_fills: %w", err)
	}
	query := `
			SELECT f.time, f.fill_id, COALESCE(f.exchange_trade_id, ''), f.order_id, COALESCE(f.exchange_order_id, ''),
			       f.attempt_id, f.intent_id, i.portfolio_id, i.venue_id, i.user_id,
			       i.symbol, i.side, f.qty::text, f.fill_price::text, f.fee::text,
			       COALESCE(f.quote_qty::text, (f.qty * f.fill_price)::text), f.fee_asset, f.status,
		       COALESCE(i.strategy_id, 0), i.environment, i.exchange, i.market, i.position_side,
		       COALESCE(i.session_id, ''), f.execution_mark::text
		FROM order_fills f
		JOIN order_intents i ON i.intent_id = f.intent_id ` + where + " ORDER BY f.time DESC"
	query, pageArgs := applyLimitOffset(query, args, limit, offset)
	rows, err := r.db.QueryContext(ctx, query, pageArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query order_fills: %w", err)
	}
	defer rows.Close()

	out := []OrderFill{}
	for rows.Next() {
		var item OrderFill
		var sideCode, statusCode, env, exchange, market, positionSide int16
		var qtyDecimal, fillPriceDecimal, feeDecimal, quoteQtyDecimal string
		var executionMarkJSON sql.NullString
		if err := rows.Scan(
			&item.Time, &item.FillID, &item.ExchangeTradeID, &item.OrderID, &item.ExchangeOrderID, &item.AttemptID,
			&item.IntentID, &item.PortfolioID, &item.VenueID, &item.UserID, &item.Symbol, &sideCode,
			&qtyDecimal, &fillPriceDecimal, &feeDecimal, &quoteQtyDecimal, &item.FeeAsset,
			&statusCode, &item.StrategyID, &env, &exchange, &market, &positionSide, &item.SessionID, &executionMarkJSON,
		); err != nil {
			return nil, 0, err
		}
		if err := assignFillDecimals(&item, qtyDecimal, fillPriceDecimal, feeDecimal, quoteQtyDecimal); err != nil {
			return nil, 0, fmt.Errorf("scan order fill exact decimals: %w", err)
		}
		if err := assignExecutionMark(&item, executionMarkJSON); err != nil {
			return nil, 0, fmt.Errorf("scan order fill execution mark: %w", err)
		}
		item.Side = orderSideText(sideCode)
		item.Status = fillStatusText(statusCode)
		item.Environment = int32(env)
		item.Exchange = int32(exchange)
		item.Market = int32(market)
		item.PositionSide, err = domain.FuturesPositionSideFromSmallInt(positionSide)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, item)
	}
	return out, total, rows.Err()
}

func (r *TimescaleRepository) ListOpenOrders(ctx context.Context, limit int) ([]lifecycle.OpenOrder, error) {
	return r.listOpenOrders(ctx, limit, false)
}

func (r *TimescaleRepository) ListOpenOrdersForRoute(ctx context.Context, portfolioID, venueID int64, exchange, environment, market int32) ([]lifecycle.OpenOrder, error) {
	if portfolioID <= 0 || venueID <= 0 || exchange <= 0 || market <= 0 {
		return nil, fmt.Errorf("route-qualified open-order lookup requires portfolio, venue, exchange, and market")
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT COALESCE(i.session_id, ''), i.portfolio_id, i.venue_id, i.user_id, i.intent_id,
		       i.environment, i.exchange, i.market, i.position_side,
		       o.attempt_id, o.order_id, COALESCE(o.exchange_order_id, ''),
		       COALESCE(NULLIF(o.client_order_id, ''), NULLIF(a.client_order_id, ''), ''),
		       i.symbol, i.side, o.orig_qty::text,
		       COALESCE(NULLIF(o.recovery_status, ''), CASE
		           WHEN o.status = $1 THEN 'OPEN'
		           WHEN o.status = $2 THEN 'PARTIALLY_FILLED'
		           ELSE ''
		       END) AS recovery_status,
		       o.recovery_started_at, o.next_check_at, o.recovery_deadline_at,
		       COALESCE(o.last_recovery_error, '')
		FROM orders o
		JOIN order_intents i ON i.intent_id = o.intent_id
		JOIN order_attempts a ON a.attempt_id = o.attempt_id
		WHERE COALESCE(NULLIF(o.recovery_status, ''), CASE
		           WHEN o.status = $1 THEN 'OPEN'
		           WHEN o.status = $2 THEN 'PARTIALLY_FILLED'
		           ELSE ''
		      END) IN ('OPEN', 'PARTIALLY_FILLED', 'FILL_PENDING', 'FEE_MISSING', 'RECOVERING')
		  AND i.portfolio_id = $3
		  AND i.venue_id = $4
		  AND i.exchange = $5
		  AND i.environment = $6
		  AND i.market = $7
		  AND (
		      COALESCE(o.exchange_order_id, '') <> ''
		      OR COALESCE(o.client_order_id, '') <> ''
		      OR COALESCE(a.client_order_id, '') <> ''
		  )
		ORDER BY o.updated_at ASC, o.time ASC, o.order_id ASC`,
		orderStatusNew, orderStatusPartiallyFilled, portfolioID, venueID, exchange, environment, market,
	)
	if err != nil {
		return nil, fmt.Errorf("list open orders for route: %w", err)
	}
	defer rows.Close()
	orders := make([]lifecycle.OpenOrder, 0)
	for rows.Next() {
		item, scanErr := scanOpenOrder(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan open order for route: %w", scanErr)
		}
		orders = append(orders, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list open orders for route rows: %w", err)
	}
	return orders, nil
}

func (r *TimescaleRepository) ListDueOpenOrders(ctx context.Context, limit int) ([]lifecycle.OpenOrder, error) {
	return r.listOpenOrders(ctx, limit, true)
}

func (r *TimescaleRepository) ResolveOpenOrderByExchangeRef(ctx context.Context, venueID int64, exchange, market int32, symbol, exchangeOrderID, clientOrderID string) (lifecycle.OpenOrder, error) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	exchangeOrderID = strings.TrimSpace(exchangeOrderID)
	clientOrderID = strings.TrimSpace(clientOrderID)
	if venueID <= 0 || exchange <= 0 || market <= 0 || symbol == "" || (exchangeOrderID == "" && clientOrderID == "") {
		return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
	}
	row := r.db.QueryRowContext(ctx, `
		SELECT COALESCE(i.session_id, ''), i.portfolio_id, i.venue_id, i.user_id, i.intent_id,
		       i.environment, i.exchange, i.market, i.position_side,
		       o.attempt_id, o.order_id, COALESCE(o.exchange_order_id, ''),
		       COALESCE(NULLIF(o.client_order_id, ''), NULLIF(a.client_order_id, ''), ''),
		       i.symbol, i.side, o.orig_qty::text,
		       COALESCE(NULLIF(o.recovery_status, ''), CASE
		           WHEN o.status = $1 THEN 'OPEN'
		           WHEN o.status = $2 THEN 'PARTIALLY_FILLED'
		           ELSE ''
		       END) AS recovery_status,
		       o.recovery_started_at, o.next_check_at, o.recovery_deadline_at,
		       COALESCE(o.last_recovery_error, '')
		FROM orders o
		JOIN order_intents i ON i.intent_id = o.intent_id
		JOIN order_attempts a ON a.attempt_id = o.attempt_id
		WHERE COALESCE(NULLIF(o.recovery_status, ''), CASE
		           WHEN o.status = $1 THEN 'OPEN'
		           WHEN o.status = $2 THEN 'PARTIALLY_FILLED'
		           ELSE ''
		       END) IN ('OPEN', 'PARTIALLY_FILLED', 'FILL_PENDING', 'FEE_MISSING', 'RECOVERING')
			  AND i.venue_id = $3
			  AND i.exchange = $4
			  AND i.market = $5
			  AND UPPER(i.symbol) = $6
			  AND (
			      ($7 <> '' AND COALESCE(o.exchange_order_id, '') = $7)
			      OR ($8 <> '' AND COALESCE(NULLIF(o.client_order_id, ''), NULLIF(a.client_order_id, ''), '') = $8)
		  )
		ORDER BY o.updated_at ASC, o.time ASC, o.order_id ASC
		LIMIT 1`,
		orderStatusNew, orderStatusPartiallyFilled, venueID, exchange, market, symbol, exchangeOrderID, clientOrderID,
	)
	item, err := scanOpenOrder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return lifecycle.OpenOrder{}, lifecycle.ErrOpenOrderNotFound
	}
	if err != nil {
		return lifecycle.OpenOrder{}, fmt.Errorf("resolve open order by exchange ref: %w", err)
	}
	return item, nil
}

func (r *TimescaleRepository) listOpenOrders(ctx context.Context, limit int, dueOnly bool) ([]lifecycle.OpenOrder, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	dueFilter := ""
	if dueOnly {
		dueFilter = "AND (o.next_check_at IS NULL OR o.next_check_at <= NOW())"
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT COALESCE(i.session_id, ''), i.portfolio_id, i.venue_id, i.user_id, i.intent_id,
		       i.environment, i.exchange, i.market, i.position_side,
		       o.attempt_id, o.order_id, COALESCE(o.exchange_order_id, ''),
		       COALESCE(NULLIF(o.client_order_id, ''), NULLIF(a.client_order_id, ''), ''),
		       i.symbol, i.side, o.orig_qty::text,
		       COALESCE(NULLIF(o.recovery_status, ''), CASE
		           WHEN o.status = $1 THEN 'OPEN'
		           WHEN o.status = $2 THEN 'PARTIALLY_FILLED'
		           ELSE ''
		       END) AS recovery_status,
		       o.recovery_started_at, o.next_check_at, o.recovery_deadline_at,
		       COALESCE(o.last_recovery_error, '')
		FROM orders o
		JOIN order_intents i ON i.intent_id = o.intent_id
		JOIN order_attempts a ON a.attempt_id = o.attempt_id
		WHERE COALESCE(NULLIF(o.recovery_status, ''), CASE
		           WHEN o.status = $1 THEN 'OPEN'
		           WHEN o.status = $2 THEN 'PARTIALLY_FILLED'
			           ELSE ''
			       END) IN ('OPEN', 'PARTIALLY_FILLED', 'FILL_PENDING', 'FEE_MISSING', 'RECOVERING')
		  `+dueFilter+`
		  AND i.venue_id > 0
		  AND (
		      COALESCE(o.exchange_order_id, '') <> ''
		      OR COALESCE(o.client_order_id, '') <> ''
		      OR COALESCE(a.client_order_id, '') <> ''
		  )
		ORDER BY o.updated_at ASC, o.time ASC, o.order_id ASC
		LIMIT $3`,
		orderStatusNew, orderStatusPartiallyFilled, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list open orders: %w", err)
	}
	defer rows.Close()

	out := make([]lifecycle.OpenOrder, 0)
	for rows.Next() {
		item, err := scanOpenOrder(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

type openOrderScanner interface {
	Scan(dest ...any) error
}

func scanOpenOrder(scanner openOrderScanner) (lifecycle.OpenOrder, error) {
	var item lifecycle.OpenOrder
	var sideCode, positionSide int16
	var recoveryStartedAt, nextCheckAt, recoveryDeadlineAt sql.NullTime
	if err := scanner.Scan(
		&item.SessionID,
		&item.PortfolioID,
		&item.VenueID,
		&item.UserID,
		&item.IntentID,
		&item.Environment,
		&item.Exchange,
		&item.Market,
		&positionSide,
		&item.AttemptID,
		&item.OrderID,
		&item.ExchangeOrderID,
		&item.ClientOrderID,
		&item.Symbol,
		&sideCode,
		&item.OrigQtyDecimal,
		&item.RecoveryStatus,
		&recoveryStartedAt,
		&nextCheckAt,
		&recoveryDeadlineAt,
		&item.LastRecoveryError,
	); err != nil {
		return lifecycle.OpenOrder{}, err
	}
	positionSideEnum, err := domain.FuturesPositionSideFromSmallInt(positionSide)
	if err != nil {
		return lifecycle.OpenOrder{}, err
	}
	item.PositionSide = positionSideEnum
	item.Side = orderSideText(sideCode)
	if recoveryStartedAt.Valid {
		item.RecoveryStartedAt = recoveryStartedAt.Time
	}
	if nextCheckAt.Valid {
		item.NextCheckAt = nextCheckAt.Time
	}
	if recoveryDeadlineAt.Valid {
		item.RecoveryDeadlineAt = recoveryDeadlineAt.Time
	}
	return item, nil
}

func (r *TimescaleRepository) MarkRecoveryExpired(ctx context.Context, orderID string, forceClosedAt time.Time, lastError string) error {
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return fmt.Errorf("order_id is required")
	}
	if forceClosedAt.IsZero() {
		forceClosedAt = time.Now().UTC()
	}
	res, err := r.db.ExecContext(ctx, `
		UPDATE orders
		SET recovery_status = 'RECOVERY_EXPIRED',
		    next_check_at = NULL,
		    force_closed_at = $2,
		    last_recovery_error = $3,
		    updated_at = $2
		WHERE order_id = $1`,
		orderID, forceClosedAt.UTC(), strings.TrimSpace(lastError),
	)
	if err != nil {
		return fmt.Errorf("mark recovery expired: %w", err)
	}
	if rows, err := res.RowsAffected(); err == nil && rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *TimescaleRepository) MarkRecoveryResolved(ctx context.Context, orderID string, state lifecycle.OrderState, resolvedAt time.Time) error {
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return fmt.Errorf("order_id is required")
	}
	status, err := recoveryResolvedStatus(state)
	if err != nil {
		return err
	}
	if status == "" {
		return fmt.Errorf("order status is required")
	}
	if resolvedAt.IsZero() {
		resolvedAt = state.UpdatedAt
	}
	if resolvedAt.IsZero() {
		resolvedAt = time.Now().UTC()
	}
	decimalValues, err := recoveryOrderStateDecimalBinds(state)
	if err != nil {
		return fmt.Errorf("bind exact recovery state: %w", err)
	}
	origRat, err := lifecycleDecimalRat(state.OrigQtyDecimal, "recovery orig_qty")
	if err != nil {
		return err
	}
	hasQtyState := origRat.Sign() > 0
	hasAvgPrice := strings.TrimSpace(state.AvgPriceDecimal) != ""
	hasPrice := decimalValues[4] != nil
	hasCumulativeQuote := decimalValues[5] != nil
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin recovery resolution: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockRecoveryOrderTx(ctx, tx, orderID); err != nil {
		return err
	}
	var hasPendingSignal bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM order_recovery_signals WHERE order_id=$1
		)`, orderID).Scan(&hasPendingSignal); err != nil {
		return fmt.Errorf("check pending recovery signals before resolution: %w", err)
	}
	if hasPendingSignal {
		return lifecycle.ErrPendingRecoverySignal
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE orders
		SET updated_at = $2,
		    status = $3,
		    exchange_order_id = COALESCE(NULLIF($4, ''), exchange_order_id),
		    client_order_id = COALESCE(NULLIF($5, ''), client_order_id),
		    orig_qty = CASE WHEN $6 THEN $7 ELSE orig_qty END,
		    executed_qty = CASE WHEN $6 THEN $8 ELSE executed_qty END,
		    remaining_qty = CASE WHEN $6 THEN $9 ELSE remaining_qty END,
		    avg_price = CASE WHEN $10 THEN $11 ELSE avg_price END,
		    price = CASE WHEN $12 THEN $13 ELSE price END,
		    cumulative_quote_qty = CASE WHEN $14 THEN $15 ELSE cumulative_quote_qty END,
		    recovery_status = $16,
		    next_check_at = NULL,
		    last_recovery_error = ''
		WHERE order_id = $1`,
		orderID,
		resolvedAt.UTC(),
		orderStatusCode(status),
		strings.TrimSpace(state.ExchangeOrderID),
		strings.TrimSpace(state.ClientOrderID),
		hasQtyState,
		decimalValues[0],
		decimalValues[1],
		decimalValues[2],
		hasAvgPrice,
		decimalValues[3],
		hasPrice,
		decimalValues[4],
		hasCumulativeQuote,
		decimalValues[5],
		status,
	)
	if err != nil {
		return fmt.Errorf("mark recovery resolved: %w", err)
	}
	if rows, err := res.RowsAffected(); err == nil && rows == 0 {
		return ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit recovery resolution: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) SaveLifecycleEvent(ctx context.Context, event lifecycle.Event) (lifecycle.Event, error) {
	event.EventType = strings.TrimSpace(event.EventType)
	event.EventSource = strings.TrimSpace(event.EventSource)
	event.ExchangeOrderID = strings.TrimSpace(firstNonEmptyString(
		event.ExchangeOrderID,
		event.FillDelta.ExchangeOrderID,
		event.OrderState.ExchangeOrderID,
	))
	event.ExchangeTradeID = strings.TrimSpace(firstNonEmptyString(event.ExchangeTradeID, event.FillDelta.ExchangeTradeID))
	event.FillDelta.Symbol = strings.ToUpper(strings.TrimSpace(firstNonEmptyString(event.FillDelta.Symbol, event.OrderState.Symbol)))
	event.OrderState.Symbol = strings.ToUpper(strings.TrimSpace(firstNonEmptyString(event.OrderState.Symbol, event.FillDelta.Symbol)))
	event.FillDelta.ExecutionMark = firstValidExecutionMark(nil, event.FillDelta.ExecutionMark)
	symbol := strings.ToUpper(strings.TrimSpace(firstNonEmptyString(event.FillDelta.Symbol, event.OrderState.Symbol)))
	if event.EventType == "" {
		return lifecycle.Event{}, fmt.Errorf("event_type is required")
	}
	if err := lifecycle.ValidateEventRouteFacts(event); err != nil {
		return lifecycle.Event{}, fmt.Errorf("invalid lifecycle event route facts: %w", err)
	}
	positionSide, err := domain.FuturesPositionSideToSmallInt(event.PositionSide)
	if err != nil {
		return lifecycle.Event{}, err
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now().UTC()
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return lifecycle.Event{}, fmt.Errorf("begin lifecycle event: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockRecoveryOrderTx(ctx, tx, event.OrderID); err != nil {
		return lifecycle.Event{}, err
	}
	signal, hasSignal, err := findPendingRecoverySignalTx(ctx, tx, event.OrderID, event.ExchangeTradeID)
	if err != nil {
		return lifecycle.Event{}, err
	}
	if hasSignal {
		event, err = promoteLifecycleEventFromSignal(event, signal)
		if err != nil {
			return lifecycle.Event{}, err
		}
	}
	eventIdentity := lifecycle.EventIdentityKey(event)

	stateApplied, stateRepeated, err := applyLifecycleOrderStateTx(ctx, tx, event)
	if err != nil {
		return lifecycle.Event{}, err
	}
	fillInserted, err := insertLifecycleOrderFillTx(ctx, tx, &event)
	if err != nil {
		return lifecycle.Event{}, err
	}
	if !stateApplied && (stateRepeated || strings.TrimSpace(event.OrderState.Status) != "") && !fillInserted {
		if existing, found, findErr := findLifecycleEventIdentityTx(ctx, tx, event, symbol, eventIdentity); findErr != nil {
			return lifecycle.Event{}, findErr
		} else if found {
			if err := preserveLifecycleExecutionMarkTx(ctx, tx, existing, &event); err != nil {
				return lifecycle.Event{}, err
			}
			event.EventID = existing.EventID
			event.CreatedAt = existing.CreatedAt
			if hasSignal {
				if err := promoteLifecycleEventTypeTx(ctx, tx, event.EventID); err != nil {
					return lifecycle.Event{}, err
				}
				if err := deleteRecoverySignalTx(ctx, tx, signal.OrderID, signal.ExchangeTradeID); err != nil {
					return lifecycle.Event{}, err
				}
			}
			if err := tx.Commit(); err != nil {
				return lifecycle.Event{}, fmt.Errorf("commit duplicate lifecycle event: %w", err)
			}
			return event, nil
		}
	}
	fillJSON, err := json.Marshal(event.FillDelta)
	if err != nil {
		return lifecycle.Event{}, fmt.Errorf("marshal fill delta: %w", err)
	}
	stateJSON, err := json.Marshal(event.OrderState)
	if err != nil {
		return lifecycle.Event{}, fmt.Errorf("marshal order state: %w", err)
	}

	err = tx.QueryRowContext(ctx, `
		INSERT INTO order_lifecycle_events (
			session_id, portfolio_id, venue_id, environment, exchange, market, position_side, side,
			intent_id, attempt_id, order_id, symbol,
			exchange_order_id, exchange_trade_id, event_type, event_source, order_status,
			fill_delta_json, order_state_json, occurred_at, event_identity
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18::jsonb,$19::jsonb,$20,$21)
		ON CONFLICT DO NOTHING
		RETURNING event_id, created_at`,
		nullableString(event.SessionID),
		event.PortfolioID,
		event.VenueID,
		event.Environment,
		event.Exchange,
		event.Market,
		positionSide,
		event.Side,
		nullableString(event.IntentID),
		nullableString(event.AttemptID),
		nullableString(event.OrderID),
		symbol,
		nullableString(event.ExchangeOrderID),
		nullableString(event.ExchangeTradeID),
		event.EventType,
		event.EventSource,
		event.OrderStatus,
		string(fillJSON),
		string(stateJSON),
		event.OccurredAt,
		nullableString(eventIdentity),
	).Scan(&event.EventID, &event.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
		if existing, found, findErr := findLifecycleEventIdentityTx(ctx, tx, event, symbol, eventIdentity); findErr != nil {
			return lifecycle.Event{}, findErr
		} else if found {
			if err := preserveLifecycleExecutionMarkTx(ctx, tx, existing, &event); err != nil {
				return lifecycle.Event{}, err
			}
			event.EventID = existing.EventID
			event.CreatedAt = existing.CreatedAt
		}
	} else if err != nil {
		return lifecycle.Event{}, fmt.Errorf("save lifecycle event: %w", err)
	}
	if hasSignal && event.EventID != 0 {
		if err := promoteLifecycleEventTypeTx(ctx, tx, event.EventID); err != nil {
			return lifecycle.Event{}, err
		}
		if err := deleteRecoverySignalTx(ctx, tx, signal.OrderID, signal.ExchangeTradeID); err != nil {
			return lifecycle.Event{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return lifecycle.Event{}, fmt.Errorf("commit lifecycle event: %w", err)
	}
	return event, nil
}

func (r *TimescaleRepository) SaveRecoverySignal(ctx context.Context, signal lifecycle.RecoverySignal) error {
	if strings.TrimSpace(signal.OrderID) == "" || signal.VenueID <= 0 || signal.Exchange <= 0 || signal.Market <= 0 ||
		strings.TrimSpace(signal.Symbol) == "" || strings.TrimSpace(signal.ExchangeOrderID) == "" ||
		strings.TrimSpace(signal.ExchangeTradeID) == "" || signal.EventType != "liquidation" ||
		signal.ExchangeEventTime.IsZero() || signal.ExchangeEventTime.UnixMilli() <= 0 {
		return fmt.Errorf("complete route-qualified recovery signal is required")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin recovery signal: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockRecoveryOrderTx(ctx, tx, signal.OrderID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO order_recovery_signals (
			order_id, exchange_trade_id, venue_id, exchange, market, symbol,
			exchange_order_id, event_type, exchange_event_time
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (order_id, exchange_trade_id) DO NOTHING`,
		signal.OrderID, signal.ExchangeTradeID, signal.VenueID, signal.Exchange, signal.Market,
		strings.ToUpper(strings.TrimSpace(signal.Symbol)), signal.ExchangeOrderID, signal.EventType, signal.ExchangeEventTime.UTC(),
	)
	if err != nil {
		return fmt.Errorf("save recovery signal: %w", err)
	}
	var eventID int64
	err = tx.QueryRowContext(ctx, `
		UPDATE order_lifecycle_events
		SET event_type='liquidation'
		WHERE order_id=$1 AND exchange_trade_id=$2
		  AND venue_id=$3 AND exchange=$4 AND market=$5
		  AND UPPER(symbol)=UPPER($6) AND exchange_order_id=$7
		RETURNING event_id`,
		signal.OrderID, signal.ExchangeTradeID, signal.VenueID, signal.Exchange, signal.Market,
		signal.Symbol, signal.ExchangeOrderID,
	).Scan(&eventID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("promote lifecycle recovery classification: %w", err)
	}
	signalPending := true
	if err == nil {
		var fillExists bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM order_fills
				WHERE order_id=$1 AND exchange_trade_id=$2
			)`, signal.OrderID, signal.ExchangeTradeID).Scan(&fillExists); err != nil {
			return fmt.Errorf("verify promoted lifecycle fill: %w", err)
		}
		if fillExists {
			if err := deleteRecoverySignalTx(ctx, tx, signal.OrderID, signal.ExchangeTradeID); err != nil {
				return err
			}
			signalPending = false
		}
	}
	if signalPending {
		if err := retainRecoveryEligibilityTx(ctx, tx, signal.OrderID, false); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit recovery signal: %w", err)
	}
	return nil
}

func lockRecoveryOrderTx(ctx context.Context, tx *sql.Tx, orderID string) error {
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return nil
	}
	var locked string
	err := tx.QueryRowContext(ctx, `SELECT order_id FROM orders WHERE order_id=$1 FOR UPDATE`, orderID).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("lock recovery order: %w", err)
	}
	return nil
}

func findPendingRecoverySignalTx(ctx context.Context, tx *sql.Tx, orderID, exchangeTradeID string) (lifecycle.RecoverySignal, bool, error) {
	orderID = strings.TrimSpace(orderID)
	exchangeTradeID = strings.TrimSpace(exchangeTradeID)
	if orderID == "" || exchangeTradeID == "" {
		return lifecycle.RecoverySignal{}, false, nil
	}
	var signal lifecycle.RecoverySignal
	err := tx.QueryRowContext(ctx, `
		SELECT order_id, venue_id, exchange, market, symbol, exchange_order_id,
		       exchange_trade_id, event_type, exchange_event_time
		FROM order_recovery_signals
		WHERE order_id=$1 AND exchange_trade_id=$2`, orderID, exchangeTradeID,
	).Scan(
		&signal.OrderID, &signal.VenueID, &signal.Exchange, &signal.Market, &signal.Symbol,
		&signal.ExchangeOrderID, &signal.ExchangeTradeID, &signal.EventType, &signal.ExchangeEventTime,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return lifecycle.RecoverySignal{}, false, nil
	}
	if err != nil {
		return lifecycle.RecoverySignal{}, false, fmt.Errorf("find pending recovery signal in lifecycle transaction: %w", err)
	}
	return signal, true, nil
}

func promoteLifecycleEventFromSignal(event lifecycle.Event, signal lifecycle.RecoverySignal) (lifecycle.Event, error) {
	order := lifecycle.OpenOrder{
		OrderID: event.OrderID, VenueID: event.VenueID, Exchange: event.Exchange, Market: event.Market,
		ExchangeOrderID: event.ExchangeOrderID, Symbol: event.FillDelta.Symbol,
	}
	if err := lifecycle.ValidateRecoverySignalMatch(signal, order, event.FillDelta); err != nil {
		return lifecycle.Event{}, err
	}
	event.EventType = signal.EventType
	return event, nil
}

func promoteLifecycleEventTypeTx(ctx context.Context, tx *sql.Tx, eventID int64) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE order_lifecycle_events
		SET event_type='liquidation'
		WHERE event_id=$1`, eventID); err != nil {
		return fmt.Errorf("promote lifecycle event classification: %w", err)
	}
	return nil
}

func deleteRecoverySignalTx(ctx context.Context, tx *sql.Tx, orderID, exchangeTradeID string) error {
	orderID = strings.TrimSpace(orderID)
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM order_recovery_signals
		WHERE order_id=$1 AND exchange_trade_id=$2`, orderID, strings.TrimSpace(exchangeTradeID)); err != nil {
		return fmt.Errorf("delete recovery signal: %w", err)
	}
	return retainRecoveryEligibilityTx(ctx, tx, orderID, true)
}

func retainRecoveryEligibilityTx(ctx context.Context, tx *sql.Tx, orderID string, onlyIfSignalPending bool) error {
	query := `
		UPDATE orders
		SET recovery_status='RECOVERING',
		    recovery_started_at=COALESCE(recovery_started_at, NOW()),
		    next_check_at=NOW(),
		    last_recovery_error='pending forced-event recovery signal',
		    updated_at=NOW()
		WHERE order_id=$1`
	if onlyIfSignalPending {
		query += ` AND EXISTS (SELECT 1 FROM order_recovery_signals WHERE order_id=$1)`
	}
	if _, err := tx.ExecContext(ctx, query, strings.TrimSpace(orderID)); err != nil {
		return fmt.Errorf("retain recovery eligibility for pending signal: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) ListPendingRecoverySignals(ctx context.Context, orderID string) ([]lifecycle.RecoverySignal, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT order_id, venue_id, exchange, market, symbol, exchange_order_id,
		       exchange_trade_id, event_type, exchange_event_time
		FROM order_recovery_signals
		WHERE order_id=$1
		ORDER BY exchange_trade_id`, strings.TrimSpace(orderID))
	if err != nil {
		return nil, fmt.Errorf("list pending recovery signals: %w", err)
	}
	defer rows.Close()
	var signals []lifecycle.RecoverySignal
	for rows.Next() {
		var signal lifecycle.RecoverySignal
		if err := rows.Scan(
			&signal.OrderID, &signal.VenueID, &signal.Exchange, &signal.Market, &signal.Symbol,
			&signal.ExchangeOrderID, &signal.ExchangeTradeID, &signal.EventType, &signal.ExchangeEventTime,
		); err != nil {
			return nil, fmt.Errorf("scan pending recovery signal: %w", err)
		}
		signals = append(signals, signal)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pending recovery signals rows: %w", err)
	}
	return signals, nil
}
func findLifecycleEventIdentityTx(ctx context.Context, tx *sql.Tx, event lifecycle.Event, symbol, eventIdentity string) (lifecycle.Event, bool, error) {
	if strings.TrimSpace(eventIdentity) == "" {
		return lifecycle.Event{}, false, nil
	}
	var existing lifecycle.Event
	var fillJSON []byte
	err := tx.QueryRowContext(ctx, `
		SELECT event_id, created_at, fill_delta_json
		FROM order_lifecycle_events
		WHERE venue_id=$1 AND exchange=$2 AND market=$3 AND symbol=$4 AND event_identity=$5
		ORDER BY event_id ASC
		LIMIT 1
		FOR UPDATE`,
		event.VenueID, event.Exchange, event.Market, symbol, eventIdentity,
	).Scan(&existing.EventID, &existing.CreatedAt, &fillJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return lifecycle.Event{}, false, nil
	}
	if err != nil {
		return lifecycle.Event{}, false, fmt.Errorf("find duplicate lifecycle event: %w", err)
	}
	if err := json.Unmarshal(fillJSON, &existing.FillDelta); err != nil {
		return lifecycle.Event{}, false, fmt.Errorf("decode duplicate lifecycle fill: %w", err)
	}
	return existing, true, nil
}

func preserveLifecycleExecutionMarkTx(ctx context.Context, tx *sql.Tx, existing lifecycle.Event, incoming *lifecycle.Event) error {
	chosen := firstValidExecutionMark(incoming.FillDelta.ExecutionMark, existing.FillDelta.ExecutionMark)
	incoming.FillDelta.ExecutionMark = chosen
	if executionMarksEqual(existing.FillDelta.ExecutionMark, chosen) {
		return nil
	}
	encoded := nullableExecutionMarkJSON(chosen)
	var persistedJSON []byte
	err := tx.QueryRowContext(ctx, `
		UPDATE order_lifecycle_events
		SET fill_delta_json = CASE
			WHEN $2::jsonb IS NULL THEN fill_delta_json - 'execution_mark'
			ELSE jsonb_set(fill_delta_json, '{execution_mark}', $2::jsonb, true)
		END
		WHERE event_id = $1
		RETURNING fill_delta_json`, existing.EventID, encoded).Scan(&persistedJSON)
	if err != nil {
		return fmt.Errorf("enrich lifecycle execution mark: %w", err)
	}
	var persisted lifecycle.FillDelta
	if err := json.Unmarshal(persistedJSON, &persisted); err != nil {
		return fmt.Errorf("read back lifecycle execution mark: %w", err)
	}
	if !executionMarksEqual(persisted.ExecutionMark, chosen) {
		return fmt.Errorf("lifecycle execution mark update did not persist selected canonical fact")
	}
	incoming.FillDelta.ExecutionMark = firstValidExecutionMark(nil, persisted.ExecutionMark)
	return nil
}

func applyLifecycleOrderStateTx(ctx context.Context, tx *sql.Tx, event lifecycle.Event) (bool, bool, error) {
	if strings.TrimSpace(event.OrderID) == "" || strings.TrimSpace(event.OrderState.Status) == "" {
		return false, false, nil
	}
	var currentStatusCode int16
	var currentExecuted string
	var currentQuote sql.NullString
	err := tx.QueryRowContext(ctx, `
		SELECT status, executed_qty::text, cumulative_quote_qty::text
		FROM orders
		WHERE order_id = $1
		FOR UPDATE`, event.OrderID).Scan(&currentStatusCode, &currentExecuted, &currentQuote)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("lock lifecycle order state: %w", err)
	}
	apply, repeat, err := evaluateOrderStateTransition(orderStatusText(currentStatusCode), currentExecuted, currentQuote.String, event.OrderState)
	if err != nil || !apply {
		return false, repeat, err
	}
	orig, err := validatedExactDecimal(event.OrderState.OrigQtyDecimal, "lifecycle orig_qty")
	if err != nil {
		return false, false, err
	}
	executed, err := validatedExactDecimal(event.OrderState.ExecutedQtyDecimal, "lifecycle executed_qty")
	if err != nil {
		return false, false, err
	}
	remaining, err := validatedExactDecimal(event.OrderState.RemainingQtyDecimal, "lifecycle remaining_qty")
	if err != nil {
		return false, false, err
	}
	average, err := validatedExactDecimal(event.OrderState.AvgPriceDecimal, "lifecycle avg_price")
	if err != nil {
		return false, false, err
	}
	origRat, err := lifecycleDecimalRat(event.OrderState.OrigQtyDecimal, "lifecycle orig_qty")
	if err != nil {
		return false, false, err
	}
	hasOrig := origRat.Sign() > 0
	hasAverage := event.OrderState.AvgPriceDecimal != ""
	hasPrice := event.OrderState.PriceDecimal != nil
	var price any
	if hasPrice {
		price, err = validatedExactDecimal(*event.OrderState.PriceDecimal, "lifecycle price")
		if err != nil {
			return false, false, err
		}
	}
	hasQuote := event.OrderState.CumulativeQuoteQtyDecimal != ""
	var quote any
	if hasQuote {
		quote, err = validatedExactDecimal(event.OrderState.CumulativeQuoteQtyDecimal, "lifecycle cumulative_quote_qty")
		if err != nil {
			return false, false, err
		}
	}
	terminal := isTerminalOrderState(event.OrderState.Status)
	_, err = tx.ExecContext(ctx, `
		UPDATE orders
		SET status = $2,
		    updated_at = GREATEST(updated_at, $3),
		    exchange_order_id = COALESCE(NULLIF($4, ''), exchange_order_id),
		    client_order_id = COALESCE(NULLIF($5, ''), client_order_id),
		    orig_qty = CASE WHEN $6 THEN $7 ELSE orig_qty END,
		    executed_qty = $8,
		    remaining_qty = CASE WHEN $6 THEN $9 ELSE remaining_qty END,
		    avg_price = CASE WHEN $10 THEN $11 ELSE avg_price END,
		    price = CASE WHEN $12 THEN $13 ELSE price END,
		    cumulative_quote_qty = CASE WHEN $14 THEN $15 ELSE cumulative_quote_qty END,
		    recovery_status = $16,
		    next_check_at = CASE WHEN $17 THEN NULL ELSE next_check_at END,
		    last_recovery_error = CASE WHEN $17 THEN '' ELSE last_recovery_error END
		WHERE order_id = $1`,
		event.OrderID, orderStatusCode(event.OrderState.Status), event.OccurredAt.UTC(),
		event.ExchangeOrderID, event.OrderState.ClientOrderID,
		hasOrig, orig, executed, remaining, hasAverage, average,
		hasPrice, price, hasQuote, quote, normalizedOrderStateStatus(event.OrderState.Status), terminal,
	)
	if err != nil {
		return false, false, fmt.Errorf("advance lifecycle order state: %w", err)
	}
	return true, false, nil
}

func insertLifecycleOrderFillTx(ctx context.Context, tx *sql.Tx, event *lifecycle.Event) (bool, error) {
	if !isLifecycleFillCandidate(*event) {
		return false, nil
	}
	qty, err := lifecycleDecimalRat(event.FillDelta.QtyDecimal, "lifecycle fill qty")
	if err != nil {
		return false, err
	}
	if qty.Sign() <= 0 {
		return false, nil
	}
	orderID := strings.TrimSpace(event.OrderID)
	tradeID := strings.TrimSpace(firstNonEmptyString(event.ExchangeTradeID, event.FillDelta.ExchangeTradeID))
	exchangeOrderID := strings.TrimSpace(firstNonEmptyString(event.ExchangeOrderID, event.FillDelta.ExchangeOrderID, event.OrderState.ExchangeOrderID))
	symbol := strings.ToUpper(strings.TrimSpace(firstNonEmptyString(event.FillDelta.Symbol, event.OrderState.Symbol)))
	if orderID == "" || tradeID == "" || strings.HasPrefix(tradeID, "-") || exchangeOrderID == "" || symbol == "" {
		return false, fmt.Errorf("real lifecycle fill requires route-qualified order and trade identity")
	}
	fillTime := event.FillDelta.TradeTime
	if fillTime.IsZero() {
		fillTime = event.OccurredAt
	}
	if fillTime.IsZero() {
		fillTime = time.Now().UTC()
	}
	status := "FILLED"
	if event.FillDelta.FeeMissing {
		status = "FEE_MISSING"
	}

	decimalValues, err := orderFillDecimalBinds(OrderFill{
		QtyDecimal:       event.FillDelta.QtyDecimal,
		FillPriceDecimal: event.FillDelta.FillPriceDecimal,
		FeeDecimal:       event.FillDelta.FeeDecimal,
		QuoteQtyDecimal:  event.FillDelta.QuoteQtyDecimal,
	})
	if err != nil {
		return false, err
	}
	executionMarkJSON := nullableExecutionMarkJSON(event.FillDelta.ExecutionMark)
	fillID := fmt.Sprintf("lifecycle-%s-%s", orderID, tradeID)
	identityResult, err := tx.ExecContext(ctx, `
		INSERT INTO order_fill_identities (
			venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id,
			fill_id, order_id, first_seen_at, last_seen_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9)
		ON CONFLICT (venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id)
		DO NOTHING`,
		event.VenueID, event.Exchange, event.Market, symbol, exchangeOrderID, tradeID,
		fillID, orderID, fillTime.UTC(),
	)
	if err != nil {
		return false, fmt.Errorf("insert lifecycle fill identity: %w", err)
	}
	affected, rowsErr := identityResult.RowsAffected()
	if rowsErr != nil {
		return false, fmt.Errorf("read lifecycle fill identity insert result: %w", rowsErr)
	}
	if affected == 0 {
		if _, updateErr := tx.ExecContext(ctx, `
			UPDATE order_fill_identities
			SET last_seen_at = GREATEST(last_seen_at, $7)
			WHERE venue_id=$1 AND exchange=$2 AND market=$3 AND symbol=$4
			  AND exchange_order_id=$5 AND exchange_trade_id=$6`,
			event.VenueID, event.Exchange, event.Market, symbol, exchangeOrderID, tradeID, fillTime.UTC(),
		); updateErr != nil {
			return false, fmt.Errorf("touch lifecycle fill identity: %w", updateErr)
		}
		canonical, canonicalErr := canonicalOrderFillExecutionMarkTx(ctx, tx, OrderFill{
			VenueID: event.VenueID, Exchange: event.Exchange, Market: event.Market, Symbol: symbol,
			ExchangeOrderID: exchangeOrderID, ExchangeTradeID: tradeID, ExecutionMark: event.FillDelta.ExecutionMark,
		})
		if canonicalErr != nil {
			return false, canonicalErr
		}
		event.FillDelta.ExecutionMark = canonical
		executionMarkJSON = nullableExecutionMarkJSON(canonical)
		if event.FillDelta.FeeMissing {
			if executionMarkJSON != nil {
				if _, markErr := tx.ExecContext(ctx, `
					UPDATE order_fills AS fill
					SET execution_mark = COALESCE(fill.execution_mark, $7::jsonb)
					FROM order_fill_identities AS identity
					WHERE identity.venue_id=$1 AND identity.exchange=$2 AND identity.market=$3 AND identity.symbol=$4
					  AND identity.exchange_order_id=$5 AND identity.exchange_trade_id=$6
					  AND fill.fill_id=identity.fill_id AND fill.order_id=identity.order_id`,
					event.VenueID, event.Exchange, event.Market, symbol, exchangeOrderID, tradeID, executionMarkJSON,
				); markErr != nil {
					return false, fmt.Errorf("enrich lifecycle fill execution mark: %w", markErr)
				}
			}
			return false, nil
		}
		enriched, enrichErr := tx.ExecContext(ctx, `
			UPDATE order_fills AS fill
			SET fee=$7, fee_asset=$8, quote_qty=$9, quote_qty_unresolved=false, status=$10
			FROM order_fill_identities AS identity
			WHERE identity.venue_id=$1 AND identity.exchange=$2 AND identity.market=$3 AND identity.symbol=$4
			  AND identity.exchange_order_id=$5 AND identity.exchange_trade_id=$6
			  AND fill.fill_id=identity.fill_id AND fill.order_id=identity.order_id
			  AND fill.status=$11`,
			event.VenueID, event.Exchange, event.Market, symbol, exchangeOrderID, tradeID,
			decimalValues[2], event.FillDelta.FeeAsset, decimalValues[3], fillStatusCode("FILLED"), fillStatusCode("FEE_MISSING"),
		)
		if enrichErr != nil {
			return false, fmt.Errorf("enrich missing lifecycle fill fee: %w", enrichErr)
		}
		if executionMarkJSON != nil {
			if _, markErr := tx.ExecContext(ctx, `
				UPDATE order_fills AS fill
				SET execution_mark = COALESCE(fill.execution_mark, $7::jsonb)
				FROM order_fill_identities AS identity
				WHERE identity.venue_id=$1 AND identity.exchange=$2 AND identity.market=$3 AND identity.symbol=$4
				  AND identity.exchange_order_id=$5 AND identity.exchange_trade_id=$6
				  AND fill.fill_id=identity.fill_id AND fill.order_id=identity.order_id`,
				event.VenueID, event.Exchange, event.Market, symbol, exchangeOrderID, tradeID, executionMarkJSON,
			); markErr != nil {
				return false, fmt.Errorf("enrich lifecycle fill execution mark: %w", markErr)
			}
		}
		if enrichedRows, rowsErr := enriched.RowsAffected(); rowsErr == nil {
			return enrichedRows == 1, nil
		}
		return false, nil
	}
	fillResult, err := tx.ExecContext(ctx, `
			INSERT INTO order_fills (
				time, fill_id, exchange_trade_id, order_id, exchange_order_id, attempt_id, intent_id,
				qty, fill_price, fee, fee_asset, quote_qty, quote_qty_unresolved, status, execution_mark
			)
			SELECT $1, $2, $3, o.order_id, COALESCE(NULLIF($4, ''), o.exchange_order_id), o.attempt_id, o.intent_id,
			       $5, $6, $7, $8, $9, false, $10, $12::jsonb
			FROM orders o
			WHERE o.order_id = $11`,
		fillTime.UTC(),
		fillID,
		tradeID,
		exchangeOrderID,
		decimalValues[0],
		decimalValues[1],
		decimalValues[2],
		event.FillDelta.FeeAsset,
		decimalValues[3],
		fillStatusCode(status),
		orderID,
		executionMarkJSON,
	)
	if err != nil {
		return false, fmt.Errorf("insert lifecycle order fill: %w", err)
	}
	if err := requireLifecycleFillRow(fillResult); err != nil {
		return false, err
	}
	return true, nil
}

func isLifecycleFillCandidate(event lifecycle.Event) bool {
	switch strings.ToLower(strings.TrimSpace(event.EventType)) {
	case "fill", "liquidation":
	default:
		return false
	}
	if strings.EqualFold(strings.TrimSpace(event.EventSource), lifecycle.EventSourcePlaceOrder) {
		return false
	}
	if strings.TrimSpace(event.OrderID) == "" {
		return false
	}
	if strings.TrimSpace(firstNonEmptyString(event.ExchangeTradeID, event.FillDelta.ExchangeTradeID)) == "" {
		return false
	}
	return true
}

func requireLifecycleFillRow(result sql.Result) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("inspect lifecycle order fill insert: %w", err)
	}
	if affected != 1 {
		return fmt.Errorf("insert lifecycle order fill: linked order is missing")
	}
	return nil
}

func (r *TimescaleRepository) ListLifecycleEvents(ctx context.Context, sessionID string, afterEventID int64, limit int) ([]lifecycle.Event, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("session_id is required")
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT event_id, COALESCE(session_id, ''), portfolio_id, venue_id,
		       environment, exchange, market, position_side, side,
		       COALESCE(intent_id, ''), COALESCE(attempt_id, ''), COALESCE(order_id, ''),
		       COALESCE(exchange_order_id, ''), COALESCE(exchange_trade_id, ''),
		       event_type, COALESCE(event_source, ''), order_status, fill_delta_json, order_state_json, occurred_at, created_at
		FROM order_lifecycle_events
		WHERE session_id = $1 AND event_id > $2
		ORDER BY event_id ASC
		LIMIT $3`, sessionID, afterEventID, limit)
	if err != nil {
		return nil, fmt.Errorf("list lifecycle events: %w", err)
	}
	defer rows.Close()

	out := []lifecycle.Event{}
	for rows.Next() {
		var event lifecycle.Event
		var positionSide int16
		var fillJSON, stateJSON []byte
		if err := rows.Scan(
			&event.EventID,
			&event.SessionID,
			&event.PortfolioID,
			&event.VenueID,
			&event.Environment,
			&event.Exchange,
			&event.Market,
			&positionSide,
			&event.Side,
			&event.IntentID,
			&event.AttemptID,
			&event.OrderID,
			&event.ExchangeOrderID,
			&event.ExchangeTradeID,
			&event.EventType,
			&event.EventSource,
			&event.OrderStatus,
			&fillJSON,
			&stateJSON,
			&event.OccurredAt,
			&event.CreatedAt,
		); err != nil {
			return nil, err
		}
		var sideErr error
		event.PositionSide, sideErr = domain.FuturesPositionSideFromSmallInt(positionSide)
		if sideErr != nil {
			return nil, sideErr
		}
		if len(fillJSON) > 0 {
			if err := json.Unmarshal(fillJSON, &event.FillDelta); err != nil {
				return nil, fmt.Errorf("unmarshal fill delta for event %d: %w", event.EventID, err)
			}
		}
		if len(stateJSON) > 0 {
			if err := json.Unmarshal(stateJSON, &event.OrderState); err != nil {
				return nil, fmt.Errorf("unmarshal order state for event %d: %w", event.EventID, err)
			}
		}
		out = append(out, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate lifecycle events: %w", err)
	}
	return out, nil
}

func nullableString(v string) any {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	return v
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func nullableInt64(v int64) any {
	if v == 0 {
		return nil
	}
	return v
}

func nullableFloat64(v float64) any {
	if v == 0 {
		return nil
	}
	return v
}

func nullableTimePtr(value *time.Time) any {
	if value == nil || value.IsZero() {
		return nil
	}
	return *value
}

func timePtrFromNull(value sql.NullTime) *time.Time {
	if !value.Valid || value.Time.IsZero() {
		return nil
	}
	t := value.Time
	return &t
}

func riskReasonsJSON(value string) string {
	if strings.TrimSpace(value) == "" {
		return "[]"
	}
	return value
}

func orderSideCode(side string) (int16, error) {
	switch strings.ToUpper(strings.TrimSpace(side)) {
	case "BUY":
		return orderSideBuy, nil
	case "SELL":
		return orderSideSell, nil
	default:
		return 0, fmt.Errorf("unsupported order side: %q", side)
	}
}

func orderSideText(code int16) string {
	switch code {
	case orderSideBuy:
		return "BUY"
	case orderSideSell:
		return "SELL"
	default:
		return ""
	}
}

func intentStatusCode(status string) int16 {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "REJECTED", "FAILED":
		return intentStatusRejected
	default:
		return intentStatusRequested
	}
}

func intentStatusText(code int16) string {
	switch code {
	case intentStatusRejected:
		return "REJECTED"
	default:
		return "REQUESTED"
	}
}

func attemptStatusCode(status string) int16 {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "FAILED":
		return attemptStatusFailed
	case "ACCEPTED":
		return attemptStatusAccepted
	case "UNKNOWN":
		return attemptStatusUnknown
	case "RECOVERING":
		return attemptStatusRecovering
	case "RECOVERED":
		return attemptStatusRecovered
	case "RECOVERY_FAILED":
		return attemptStatusRecoveryFailed
	case "RISK_REJECTED":
		return attemptStatusRiskRejected
	default:
		return attemptStatusPending
	}
}

func attemptStatusText(code int16) string {
	switch code {
	case attemptStatusFailed:
		return "FAILED"
	case attemptStatusAccepted:
		return "ACCEPTED"
	case attemptStatusUnknown:
		return "UNKNOWN"
	case attemptStatusRecovering:
		return "RECOVERING"
	case attemptStatusRecovered:
		return "RECOVERED"
	case attemptStatusRecoveryFailed:
		return "RECOVERY_FAILED"
	case attemptStatusRiskRejected:
		return "RISK_REJECTED"
	default:
		return "PENDING"
	}
}

func orderStatusCode(status string) int16 {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "PARTIALLY_FILLED":
		return orderStatusPartiallyFilled
	case "FILLED":
		return orderStatusFilled
	case "CANCELED", "CANCELLED":
		return orderStatusCanceled
	case "FAILED", "REJECTED":
		return orderStatusFailed
	case "EXPIRED":
		return orderStatusExpired
	default:
		return orderStatusNew
	}
}

func orderStatusText(code int16) string {
	switch code {
	case orderStatusPartiallyFilled:
		return "PARTIALLY_FILLED"
	case orderStatusFilled:
		return "FILLED"
	case orderStatusCanceled:
		return "CANCELED"
	case orderStatusFailed:
		return "FAILED"
	case orderStatusExpired:
		return "EXPIRED"
	default:
		return "NEW"
	}
}

func fillStatusCode(status string) int16 {
	if strings.EqualFold(strings.TrimSpace(status), "FEE_MISSING") {
		return fillStatusFeeMissing
	}
	return fillStatusFilled
}

func fillStatusText(code int16) string {
	if code == fillStatusFeeMissing {
		return "FEE_MISSING"
	}
	return "FILLED"
}
