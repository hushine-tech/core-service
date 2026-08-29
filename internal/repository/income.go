package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lib/pq"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/income"
)

const incomeEntryColumns = `
	income_entry_id, session_id, venue_id, income_type, source,
	external_transaction_id, settlement_key, symbol, asset, occurred_at,
	calculated_amount, exchange_amount, applied_amount, reconciliation_delta,
	calculation_details, raw_payload, status, created_at, updated_at`

type incomeQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (r *TimescaleRepository) ListFundingReconciliationCandidates(
	ctx context.Context,
	now time.Time,
	hardGrace time.Duration,
) ([]income.ReconciliationCandidate, error) {
	if hardGrace <= 0 {
		return nil, fmt.Errorf("Funding reconciliation hard grace must be positive")
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT sv.session_id, sv.portfolio_id, sv.user_id, sv.venue_id,
		       sv.exchange, sv.environment, sv.market, sv.margin_mode, sv.position_mode,
		       s.started_at, s.completed_at,
		       (SELECT COUNT(*)
		          FROM venue_income_entries vie
		         WHERE vie.session_id = sv.session_id
		           AND vie.venue_id = sv.venue_id
		           AND vie.income_type = 'FUNDING_FEE'
		           AND vie.status = 'pending_actual') AS pending_count,
		       ARRAY(
		           SELECT vie.settlement_key
		             FROM venue_income_entries vie
		            WHERE vie.session_id = sv.session_id
		              AND vie.venue_id = sv.venue_id
		              AND vie.income_type = 'FUNDING_FEE'
		              AND vie.status = 'pending_actual'
		            ORDER BY vie.settlement_key
		       ) AS pending_settlement_keys
		FROM session_venues sv
		JOIN strategy_sessions s ON s.session_id = sv.session_id
		WHERE sv.market = $1
		  AND sv.environment IN ($2, $3)
		  AND s.started_at IS NOT NULL
		  AND (
		        s.completed_at IS NULL
		        OR s.completed_at >= $4
		        OR EXISTS (
		            SELECT 1
		              FROM venue_income_entries pending
		             WHERE pending.session_id = sv.session_id
		               AND pending.venue_id = sv.venue_id
		               AND pending.income_type = 'FUNDING_FEE'
		               AND pending.status = 'pending_actual'
		        )
		      )
		ORDER BY s.started_at, sv.session_id, sv.venue_id`,
		int16(domain.MarketPerpetualFutures),
		int16(domain.EnvironmentDemo),
		int16(domain.EnvironmentLive),
		now.UTC().Add(-hardGrace),
	)
	if err != nil {
		return nil, fmt.Errorf("list Funding reconciliation candidates: %w", err)
	}
	defer rows.Close()

	candidates := make([]income.ReconciliationCandidate, 0)
	for rows.Next() {
		var candidate income.ReconciliationCandidate
		var exchange, environment, market int16
		var completedAt sql.NullTime
		if err := rows.Scan(
			&candidate.SessionID, &candidate.PortfolioID, &candidate.UserID, &candidate.Route.VenueID,
			&exchange, &environment, &market, &candidate.MarginMode, &candidate.PositionMode,
			&candidate.StartedAt, &completedAt, &candidate.PendingCount, pq.Array(&candidate.PendingSettlementKeys),
		); err != nil {
			return nil, fmt.Errorf("scan Funding reconciliation candidate: %w", err)
		}
		candidate.Route.Exchange = domain.Exchange(exchange)
		candidate.Route.Environment = domain.Environment(environment)
		candidate.Route.Market = domain.Market(market)
		if completedAt.Valid {
			completed := completedAt.Time
			candidate.CompletedAt = &completed
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate Funding reconciliation candidates: %w", err)
	}
	return candidates, nil
}

var _ income.ReconciliationCandidateSource = (*TimescaleRepository)(nil)

func (r *TimescaleRepository) FundingProjectionSnapshot(
	ctx context.Context,
	candidate income.ReconciliationCandidate,
) (domain.OnlinePortfolioInfo, error) {
	route := candidate.Route
	if strings.TrimSpace(candidate.SessionID) == "" || candidate.PortfolioID <= 0 || candidate.UserID <= 0 ||
		route.VenueID <= 0 || route.Market != domain.MarketPerpetualFutures {
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("invalid Funding projection snapshot identity")
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT ps.time, ps.portfolio_id, ps.environment, ps.total_value,
		       ps.wallet_balance, ps.available_balance, ps.snapshot_json
		FROM portfolio_snapshots ps
		JOIN session_venues sv
		  ON sv.session_id = ps.session_id
		 AND sv.venue_id = $1
		WHERE ps.session_id = $2
		  AND ps.portfolio_id = $3
		  AND ps.user_id = $4
		  AND ps.snapshot_reason = $5
		  AND sv.exchange = $6
		  AND sv.environment = $7
		  AND sv.market = $8
		ORDER BY ps.time ASC
		LIMIT 2`,
		route.VenueID, candidate.SessionID, candidate.PortfolioID, candidate.UserID,
		int16(domain.SnapshotReasonStrategyStart), int16(route.Exchange), int16(route.Environment), int16(route.Market),
	)
	if err != nil {
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("read Funding Session start snapshot: %w", err)
	}
	defer rows.Close()
	snapshots := make([]domain.OnlinePortfolioInfo, 0, 2)
	for rows.Next() {
		var snapshot domain.OnlinePortfolioInfo
		var environment int16
		var raw []byte
		if err := rows.Scan(
			&snapshot.UpdatedAt, &snapshot.PortfolioID, &environment, &snapshot.TotalValue,
			&snapshot.WalletBalance, &snapshot.AvailableBalance, &raw,
		); err != nil {
			return domain.OnlinePortfolioInfo{}, fmt.Errorf("scan Funding Session start snapshot: %w", err)
		}
		decoded, err := unmarshalPortfolioSnapshotJSON(raw, "Funding Session start")
		if err != nil {
			return domain.OnlinePortfolioInfo{}, err
		}
		snapshot.Environment = domain.Environment(environment)
		snapshot.Futures = decoded.Futures
		snapshot.Spot = decoded.Spot
		snapshots = append(snapshots, snapshot)
	}
	if err := rows.Err(); err != nil {
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("iterate Funding Session start snapshots: %w", err)
	}
	switch len(snapshots) {
	case 0:
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("Funding projection requires one exact Session start snapshot: %w", ErrNotFound)
	case 1:
		return snapshots[0], nil
	default:
		return domain.OnlinePortfolioInfo{}, fmt.Errorf("Funding projection has ambiguous Session start snapshots")
	}
}

var _ income.ProjectionSnapshotReader = (*TimescaleRepository)(nil)

func (r *TimescaleRepository) FindSessionVenueAt(
	ctx context.Context,
	venueID int64,
	occurredAt time.Time,
) (income.SessionVenue, error) {
	return findIncomeSessionVenueAt(ctx, r.db, venueID, occurredAt, false)
}

func (r *TimescaleRepository) FindBacktestSessionVenue(
	ctx context.Context,
	userID int64,
	sessionID string,
	route adapter.Route,
	fundingTime time.Time,
) (income.SessionVenue, error) {
	return findBacktestSessionVenue(ctx, r.db, userID, sessionID, route, fundingTime, false)
}

func findBacktestSessionVenue(
	ctx context.Context,
	q incomeQueryer,
	userID int64,
	sessionID string,
	route adapter.Route,
	fundingTime time.Time,
	lock bool,
) (income.SessionVenue, error) {
	if userID <= 0 || strings.TrimSpace(sessionID) == "" || route.VenueID <= 0 || fundingTime.IsZero() ||
		route.Environment != domain.EnvironmentBacktest || route.Market != domain.MarketPerpetualFutures {
		return income.SessionVenue{}, fmt.Errorf("%w: Backtest Session/Venue is not eligible", income.ErrIntegrity)
	}
	query := `
		SELECT sv.session_id, sv.venue_id, sv.portfolio_id, sv.user_id, s.strategy_id,
		       sv.exchange, sv.market, sv.environment, sv.margin_mode, sv.position_mode,
		       s.started_at, s.completed_at, s.user_id, s.environment, s.status, s.start_time_ms, s.end_time_ms
		FROM strategy_sessions s
		JOIN session_venues sv ON sv.session_id = s.session_id
		WHERE s.session_id = $1
		  AND sv.venue_id = $2`
	if lock {
		query += ` FOR UPDATE OF s, sv`
	}
	rows, err := q.QueryContext(ctx, query, strings.TrimSpace(sessionID), route.VenueID)
	if err != nil {
		return income.SessionVenue{}, fmt.Errorf("find Backtest Session Venue: %w", err)
	}
	defer rows.Close()

	matches := make([]income.SessionVenue, 0, 1)
	var sessionUserID int64
	var sessionEnvironment, sessionStatus int16
	var startTimeMS, endTimeMS sql.NullInt64
	for rows.Next() {
		var match income.SessionVenue
		var strategyID sql.NullInt64
		var completedAt sql.NullTime
		if err := rows.Scan(
			&match.SessionID, &match.VenueID, &match.PortfolioID, &match.UserID, &strategyID,
			&match.Exchange, &match.Market, &match.Environment, &match.MarginMode, &match.PositionMode,
			&match.StartedAt, &completedAt, &sessionUserID, &sessionEnvironment, &sessionStatus, &startTimeMS, &endTimeMS,
		); err != nil {
			return income.SessionVenue{}, fmt.Errorf("scan Backtest Session Venue: %w", err)
		}
		if strategyID.Valid {
			match.StrategyID = strategyID.Int64
		}
		if completedAt.Valid {
			completed := completedAt.Time
			match.CompletedAt = &completed
		}
		matches = append(matches, match)
	}
	if err := rows.Err(); err != nil {
		return income.SessionVenue{}, fmt.Errorf("iterate Backtest Session Venue: %w", err)
	}
	if len(matches) != 1 {
		return income.SessionVenue{}, fmt.Errorf("%w: Backtest Session/Venue is not eligible", income.ErrIntegrity)
	}
	owner := matches[0]
	fundingTimeMS := fundingTime.UTC().UnixMilli()
	if owner.UserID != userID || sessionUserID != userID || owner.SessionID != strings.TrimSpace(sessionID) || owner.VenueID != route.VenueID ||
		owner.Exchange != int16(route.Exchange) || owner.Market != int16(route.Market) || owner.Environment != int16(route.Environment) ||
		sessionEnvironment != int16(domain.EnvironmentBacktest) || sessionStatus != sessionStatusCode("running") ||
		!startTimeMS.Valid || !endTimeMS.Valid || fundingTimeMS < startTimeMS.Int64 || fundingTimeMS >= endTimeMS.Int64 {
		return income.SessionVenue{}, fmt.Errorf("%w: Backtest Session/Venue is not eligible", income.ErrIntegrity)
	}
	return owner, nil
}

func findIncomeSessionVenueAt(
	ctx context.Context,
	q incomeQueryer,
	venueID int64,
	occurredAt time.Time,
	lock bool,
) (income.SessionVenue, error) {
	query := `
		SELECT sv.session_id, sv.venue_id, sv.portfolio_id, sv.user_id, s.strategy_id,
		       sv.exchange, sv.market, sv.environment, sv.margin_mode, sv.position_mode,
		       s.started_at, s.completed_at
		FROM session_venues sv
		JOIN strategy_sessions s ON s.session_id = sv.session_id
		WHERE sv.venue_id = $1
		  AND s.started_at IS NOT NULL
		  AND s.started_at <= $2
		  AND (s.completed_at IS NULL OR $2 < s.completed_at)
		ORDER BY s.started_at, sv.session_id
		LIMIT 2`
	if lock {
		query += ` FOR UPDATE OF s, sv`
	}
	rows, err := q.QueryContext(ctx, query, venueID, occurredAt.UTC())
	if err != nil {
		return income.SessionVenue{}, fmt.Errorf("find Income Session Venue at occurrence: %w", err)
	}
	defer rows.Close()

	matches := make([]income.SessionVenue, 0, 2)
	for rows.Next() {
		var match income.SessionVenue
		var strategyID sql.NullInt64
		var completedAt sql.NullTime
		if err := rows.Scan(
			&match.SessionID, &match.VenueID, &match.PortfolioID, &match.UserID,
			&strategyID,
			&match.Exchange, &match.Market, &match.Environment, &match.MarginMode, &match.PositionMode,
			&match.StartedAt, &completedAt,
		); err != nil {
			return income.SessionVenue{}, fmt.Errorf("scan Income Session Venue: %w", err)
		}
		if completedAt.Valid {
			completed := completedAt.Time
			match.CompletedAt = &completed
		}
		if strategyID.Valid {
			match.StrategyID = strategyID.Int64
		}
		matches = append(matches, match)
	}
	if err := rows.Err(); err != nil {
		return income.SessionVenue{}, fmt.Errorf("iterate Income Session Venues: %w", err)
	}
	switch len(matches) {
	case 0:
		return income.SessionVenue{}, &income.OfflineError{VenueID: venueID, OccurredAt: occurredAt}
	case 1:
		return matches[0], nil
	default:
		return income.SessionVenue{}, &income.IntegrityError{VenueID: venueID, OccurredAt: occurredAt, Matches: len(matches)}
	}
}

func (r *TimescaleRepository) UpsertAndApply(
	ctx context.Context,
	request income.ApplyRequest,
) (income.Entry, income.ApplyOutcome, error) {
	if err := r.validateIncomeApplyRequest(ctx, request); err != nil {
		return income.Entry{}, income.ApplyOutcome{}, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return income.Entry{}, income.ApplyOutcome{}, fmt.Errorf("begin Income apply: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck

	var owner income.SessionVenue
	if request.Entry.Source == income.SourceBacktest {
		owner, err = findBacktestSessionVenue(
			ctx, tx, request.UserID, request.Entry.SessionID, request.Route, request.Entry.OccurredAt, true,
		)
	} else {
		owner, err = findIncomeSessionVenueAt(ctx, tx, request.Entry.VenueID, request.Entry.OccurredAt, true)
	}
	if err != nil {
		return income.Entry{}, income.ApplyOutcome{}, err
	}
	if request.Entry.Source == income.SourceBacktest {
		if err := validateLockedBacktestWalletLegs(owner, request.Entry, request.WalletLegs); err != nil {
			return income.Entry{}, income.ApplyOutcome{}, err
		}
	}
	if request.Entry.SessionID != "" && request.Entry.SessionID != owner.SessionID {
		return income.Entry{}, income.ApplyOutcome{}, fmt.Errorf(
			"%w: requested session_id=%s occurrence session_id=%s",
			income.ErrIntegrity, request.Entry.SessionID, owner.SessionID,
		)
	}
	request.Entry.SessionID = owner.SessionID

	external, err := findIncomeByExternalKeyForUpdate(ctx, tx, request.Entry)
	if err != nil {
		return income.Entry{}, income.ApplyOutcome{}, err
	}
	settlement, err := findIncomeBySettlementKeyForUpdate(ctx, tx, request.Entry)
	if err != nil {
		return income.Entry{}, income.ApplyOutcome{}, err
	}
	if external != nil && settlement != nil && external.IncomeEntryID != settlement.IncomeEntryID {
		return income.Entry{}, income.ApplyOutcome{}, &income.KeyConflictError{
			ExternalIncomeEntryID:   external.IncomeEntryID,
			SettlementIncomeEntryID: settlement.IncomeEntryID,
		}
	}

	existing := external
	if existing == nil {
		existing = settlement
	}
	entry, outcome, shouldApply, err := mergeIncomeEntry(ctx, tx, request.Entry, existing)
	if err != nil {
		return income.Entry{}, income.ApplyOutcome{}, err
	}
	if shouldApply {
		if err := applyIncomeToWallets(ctx, tx, owner, entry, request.WalletLegs); err != nil {
			return income.Entry{}, income.ApplyOutcome{}, err
		}
		if err := insertIncomeHistoricalSnapshot(ctx, tx, owner, entry.OccurredAt); err != nil {
			return income.Entry{}, income.ApplyOutcome{}, err
		}
		outcome.Applied = true
	}
	if err := tx.Commit(); err != nil {
		return income.Entry{}, income.ApplyOutcome{}, fmt.Errorf("commit Income apply: %w", err)
	}
	return entry, outcome, nil
}

func validateLockedBacktestWalletLegs(
	owner income.SessionVenue,
	entry income.Entry,
	legs []income.WalletApplicationLeg,
) error {
	entrySymbol := strings.ToUpper(strings.TrimSpace(entry.Symbol))
	entryAsset := strings.ToUpper(strings.TrimSpace(entry.Asset))
	if entry.Symbol != entrySymbol || entry.Asset != entryAsset || len(legs) == 0 {
		return fmt.Errorf("%w: invalid canonical Backtest Income identity or wallet legs", income.ErrIntegrity)
	}

	var expectedMarginMode string
	switch domain.MarginMode(owner.MarginMode) {
	case domain.MarginModeCross:
		expectedMarginMode = "cross"
	case domain.MarginModeIsolated:
		expectedMarginMode = "isolated"
	default:
		return fmt.Errorf("%w: invalid Backtest Venue margin mode", income.ErrIntegrity)
	}
	positionMode := domain.PositionMode(owner.PositionMode)
	if positionMode != domain.PositionModeOneWay && positionMode != domain.PositionModeHedge {
		return fmt.Errorf("%w: invalid Backtest Venue position mode", income.ErrIntegrity)
	}

	seen := make(map[string]struct{}, len(legs))
	for _, leg := range legs {
		symbol := strings.ToUpper(strings.TrimSpace(leg.Symbol))
		positionSide := strings.ToUpper(strings.TrimSpace(leg.PositionSide))
		marginMode := strings.ToLower(strings.TrimSpace(leg.MarginMode))
		if leg.Symbol != symbol || leg.PositionSide != positionSide || leg.MarginMode != marginMode ||
			symbol != entrySymbol || marginMode != expectedMarginMode {
			return fmt.Errorf("%w: Backtest wallet leg does not match locked Venue", income.ErrIntegrity)
		}
		switch positionMode {
		case domain.PositionModeOneWay:
			if positionSide != "BOTH" {
				return fmt.Errorf("%w: Backtest wallet leg does not match ONE_WAY mode", income.ErrIntegrity)
			}
		case domain.PositionModeHedge:
			if positionSide != "LONG" && positionSide != "SHORT" {
				return fmt.Errorf("%w: Backtest wallet leg does not match HEDGE mode", income.ErrIntegrity)
			}
		}
		key := symbol + "\x00" + positionSide
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("%w: duplicate Backtest wallet leg", income.ErrIntegrity)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func insertIncomeHistoricalSnapshot(
	ctx context.Context,
	tx *sql.Tx,
	owner income.SessionVenue,
	occurredAt time.Time,
) error {
	result, err := tx.ExecContext(ctx, `
		INSERT INTO portfolio_snapshots (
			time, portfolio_id, user_id, environment,
			total_value, wallet_balance, available_balance,
			snapshot_reason, strategy_id, session_id, snapshot_json
		)
		SELECT $1, portfolio_id, user_id, environment,
		       total_value, wallet_balance, available_balance,
		       $2, NULLIF($3, 0), $4, snapshot_json
		FROM portfolios
		WHERE portfolio_id = $5`,
		occurredAt.UTC(), int16(domain.SnapshotReasonIncomeApplied), owner.StrategyID,
		owner.SessionID, owner.PortfolioID,
	)
	if err != nil {
		return fmt.Errorf("insert historical Income Portfolio snapshot: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count historical Income Portfolio snapshot insert: %w", err)
	}
	if rows != 1 {
		return fmt.Errorf("insert historical Income Portfolio snapshot: %w", ErrNotFound)
	}
	return nil
}

func (r *TimescaleRepository) validateIncomeApplyRequest(ctx context.Context, request income.ApplyRequest) error {
	entry := request.Entry
	if entry.VenueID <= 0 || strings.TrimSpace(entry.IncomeType) == "" || strings.TrimSpace(entry.SettlementKey) == "" ||
		strings.TrimSpace(entry.Symbol) == "" || strings.TrimSpace(entry.Asset) == "" || entry.OccurredAt.IsZero() {
		return fmt.Errorf("invalid Income identity")
	}
	switch entry.Source {
	case income.SourceExchange, income.SourceBacktest:
	default:
		return fmt.Errorf("invalid Income source %q", entry.Source)
	}
	switch entry.Status {
	case income.EntryPendingActual, income.EntryConfirmed, income.EntryCalculated:
	default:
		return fmt.Errorf("invalid Income status %q", entry.Status)
	}
	if strings.TrimSpace(entry.CalculatedAmountDecimal) == "" || strings.TrimSpace(entry.AppliedAmountDecimal) == "" ||
		strings.TrimSpace(entry.ReconciliationDeltaDecimal) == "" {
		return fmt.Errorf("invalid Income decimal fields")
	}
	switch entry.Source {
	case income.SourceExchange:
		switch entry.Status {
		case income.EntryPendingActual:
			return nil
		case income.EntryConfirmed:
			if strings.TrimSpace(entry.ExternalTransactionID) == "" {
				return fmt.Errorf("confirmed Exchange Income requires external transaction ID")
			}
			if entry.ExchangeAmountDecimal == nil {
				return fmt.Errorf("confirmed Exchange Income requires exchange amount")
			}
			return r.validateExactIncomeAmountsEqual(
				ctx, entry.AppliedAmountDecimal, *entry.ExchangeAmountDecimal, "applied", "exchange",
			)
		default:
			return fmt.Errorf("invalid Exchange Income status %q", entry.Status)
		}
	case income.SourceBacktest:
		if request.UserID <= 0 || request.Route.VenueID != entry.VenueID || request.Route.Exchange <= 0 ||
			request.Route.Environment != domain.EnvironmentBacktest || request.Route.Market != domain.MarketPerpetualFutures {
			return fmt.Errorf("invalid Backtest Income authorization")
		}
		if entry.Status != income.EntryCalculated {
			return fmt.Errorf("invalid Backtest Income status %q", entry.Status)
		}
		if entry.ExternalTransactionID != "" {
			return fmt.Errorf("calculated Backtest Income cannot have external transaction ID")
		}
		if entry.ExchangeAmountDecimal != nil {
			return fmt.Errorf("calculated Backtest Income cannot have exchange amount")
		}
		return r.validateExactIncomeAmountsEqual(
			ctx, entry.AppliedAmountDecimal, entry.CalculatedAmountDecimal, "applied", "calculated",
		)
	}
	return fmt.Errorf("invalid Income source %q", entry.Source)
}

func (r *TimescaleRepository) validateExactIncomeAmountsEqual(
	ctx context.Context,
	left string,
	right string,
	leftName string,
	rightName string,
) error {
	var equal bool
	if err := r.db.QueryRowContext(ctx, `
		SELECT $1::numeric(38,18) = $2::numeric(38,18)`, left, right).Scan(&equal); err != nil {
		return fmt.Errorf("validate exact Income %s/%s amounts: %w", leftName, rightName, err)
	}
	if !equal {
		return fmt.Errorf("Income %s amount does not equal %s amount", leftName, rightName)
	}
	return nil
}

func findIncomeByExternalKeyForUpdate(
	ctx context.Context,
	tx *sql.Tx,
	entry income.Entry,
) (*income.Entry, error) {
	if strings.TrimSpace(entry.ExternalTransactionID) == "" {
		return nil, nil
	}
	row := tx.QueryRowContext(ctx, `SELECT `+incomeEntryColumns+`
		FROM venue_income_entries
		WHERE venue_id = $1 AND income_type = $2 AND external_transaction_id = $3
		FOR UPDATE`, entry.VenueID, entry.IncomeType, entry.ExternalTransactionID)
	return scanOptionalIncomeEntry(row, "external transaction")
}

func findIncomeBySettlementKeyForUpdate(
	ctx context.Context,
	tx *sql.Tx,
	entry income.Entry,
) (*income.Entry, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+incomeEntryColumns+`
		FROM venue_income_entries
		WHERE session_id = $1 AND venue_id = $2 AND income_type = $3 AND settlement_key = $4
		FOR UPDATE`, entry.SessionID, entry.VenueID, entry.IncomeType, entry.SettlementKey)
	return scanOptionalIncomeEntry(row, "settlement")
}

func scanOptionalIncomeEntry(row *sql.Row, key string) (*income.Entry, error) {
	entry, err := scanIncomeEntry(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find Income by %s key: %w", key, err)
	}
	return &entry, nil
}

func mergeIncomeEntry(
	ctx context.Context,
	tx *sql.Tx,
	incoming income.Entry,
	existing *income.Entry,
) (income.Entry, income.ApplyOutcome, bool, error) {
	if existing == nil {
		entry, err := insertIncomeEntry(ctx, tx, incoming)
		if err != nil {
			return income.Entry{}, income.ApplyOutcome{}, false, err
		}
		shouldApply := entry.Status == income.EntryConfirmed || entry.Status == income.EntryCalculated
		return entry, income.ApplyOutcome{Created: true}, shouldApply, nil
	}

	if existing.SessionID != incoming.SessionID || existing.VenueID != incoming.VenueID ||
		existing.IncomeType != incoming.IncomeType {
		return income.Entry{}, income.ApplyOutcome{}, false, fmt.Errorf("%w: existing Income route does not match occurrence owner", income.ErrIntegrity)
	}
	if existing.Status != income.EntryPendingActual {
		return *existing, income.ApplyOutcome{}, false, nil
	}
	if incoming.Status == income.EntryPendingActual {
		return *existing, income.ApplyOutcome{}, false, nil
	}
	if incoming.Status != income.EntryConfirmed {
		return income.Entry{}, income.ApplyOutcome{}, false, fmt.Errorf(
			"invalid Income transition %s -> %s", existing.Status, incoming.Status,
		)
	}
	if existing.ExternalTransactionID != "" && incoming.ExternalTransactionID != "" &&
		existing.ExternalTransactionID != incoming.ExternalTransactionID {
		return income.Entry{}, income.ApplyOutcome{}, false, fmt.Errorf("%w: pending Income external transaction changed", income.ErrKeyConflict)
	}

	calculationDetails, rawPayload := normalizedIncomeJSON(incoming)
	row := tx.QueryRowContext(ctx, `
		UPDATE venue_income_entries
		SET external_transaction_id = COALESCE(NULLIF($1, ''), external_transaction_id),
		    calculated_amount = $2::numeric(38,18),
		    exchange_amount = $3::numeric(38,18),
		    applied_amount = $4::numeric(38,18),
		    reconciliation_delta = $5::numeric(38,18),
		    calculation_details = $6::jsonb,
		    raw_payload = $7::jsonb,
		    status = $8,
		    updated_at = NOW()
		WHERE income_entry_id = $9 AND status = $10
		RETURNING `+incomeEntryColumns,
		incoming.ExternalTransactionID, incoming.CalculatedAmountDecimal, nullableIncomeDecimal(incoming.ExchangeAmountDecimal),
		incoming.AppliedAmountDecimal, incoming.ReconciliationDeltaDecimal,
		string(calculationDetails), string(rawPayload), string(income.EntryConfirmed), existing.IncomeEntryID, string(income.EntryPendingActual),
	)
	entry, err := scanIncomeEntry(row)
	if err != nil {
		return income.Entry{}, income.ApplyOutcome{}, false, fmt.Errorf("confirm pending Income: %w", err)
	}
	return entry, income.ApplyOutcome{Transitioned: true}, true, nil
}

func insertIncomeEntry(ctx context.Context, tx *sql.Tx, entry income.Entry) (income.Entry, error) {
	calculationDetails, rawPayload := normalizedIncomeJSON(entry)
	row := tx.QueryRowContext(ctx, `
		INSERT INTO venue_income_entries (
			session_id, venue_id, income_type, source, external_transaction_id,
			settlement_key, symbol, asset, occurred_at, calculated_amount,
			exchange_amount, applied_amount, reconciliation_delta,
			calculation_details, raw_payload, status
		) VALUES (
			$1, $2, $3, $4, NULLIF($5, ''),
			$6, $7, $8, $9, $10::numeric(38,18),
			$11::numeric(38,18), $12::numeric(38,18), $13::numeric(38,18),
			$14::jsonb, $15::jsonb, $16
		)
		RETURNING `+incomeEntryColumns,
		entry.SessionID, entry.VenueID, entry.IncomeType, string(entry.Source), entry.ExternalTransactionID,
		entry.SettlementKey, entry.Symbol, entry.Asset, entry.OccurredAt.UTC(), entry.CalculatedAmountDecimal,
		nullableIncomeDecimal(entry.ExchangeAmountDecimal), entry.AppliedAmountDecimal, entry.ReconciliationDeltaDecimal,
		string(calculationDetails), string(rawPayload), string(entry.Status),
	)
	inserted, err := scanIncomeEntry(row)
	if err != nil {
		return income.Entry{}, fmt.Errorf("insert Income: %w", err)
	}
	return inserted, nil
}

func normalizedIncomeJSON(entry income.Entry) (json.RawMessage, json.RawMessage) {
	calculationDetails := entry.CalculationDetails
	if len(calculationDetails) == 0 {
		calculationDetails = json.RawMessage(`[]`)
	}
	rawPayload := entry.RawPayload
	if len(rawPayload) == 0 {
		rawPayload = json.RawMessage(`{}`)
	}
	return calculationDetails, rawPayload
}

func nullableIncomeDecimal(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func applyIncomeToWallets(
	ctx context.Context,
	tx *sql.Tx,
	owner income.SessionVenue,
	entry income.Entry,
	legs []income.WalletApplicationLeg,
) error {
	legAmounts := make([]string, 0, len(legs))
	crossAmounts := make([]string, 0, len(legs))
	for _, leg := range legs {
		legAmounts = append(legAmounts, leg.AmountDecimal)
		switch strings.ToLower(strings.TrimSpace(leg.MarginMode)) {
		case "cross":
			crossAmounts = append(crossAmounts, leg.AmountDecimal)
		case "isolated":
		default:
			return fmt.Errorf("invalid Income wallet leg margin mode %q", leg.MarginMode)
		}
	}
	var amountsMatch bool
	var crossAmount string
	err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(amount::numeric(38,18)), 0) = $2::numeric(38,18)
		FROM unnest($1::text[]) AS amount`, pq.Array(legAmounts), entry.AppliedAmountDecimal).Scan(&amountsMatch)
	if err != nil {
		return fmt.Errorf("validate exact Income wallet legs: %w", err)
	}
	if !amountsMatch {
		return fmt.Errorf("Income wallet legs do not sum to applied amount")
	}
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(amount::numeric(38,18)), 0)::numeric(38,18)::text
		FROM unnest($1::text[]) AS amount`, pq.Array(crossAmounts)).Scan(&crossAmount); err != nil {
		return fmt.Errorf("sum exact Cross Income wallet legs: %w", err)
	}

	var walletPortfolioID sql.NullInt64
	if err := tx.QueryRowContext(ctx, `
		SELECT portfolio_id FROM venue_wallet_states WHERE venue_id = $1 FOR UPDATE`, owner.VenueID).Scan(&walletPortfolioID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("apply Income Venue wallet: %w", ErrNotFound)
		}
		return fmt.Errorf("lock Income Venue wallet: %w", err)
	}
	if !walletPortfolioID.Valid || walletPortfolioID.Int64 != owner.PortfolioID {
		return fmt.Errorf("%w: Income Venue wallet Portfolio mismatch", income.ErrIntegrity)
	}
	if err := lockIncomePortfolio(ctx, tx, owner.PortfolioID); err != nil {
		return err
	}

	if err := updateIncomeWalletAggregate(ctx, tx, "venue_wallet_states", "venue_id", owner.VenueID, entry.AppliedAmountDecimal, crossAmount, entry.IncomeEntryID); err != nil {
		return err
	}
	if err := updateIncomeWalletAggregate(ctx, tx, "portfolios", "portfolio_id", owner.PortfolioID, entry.AppliedAmountDecimal, crossAmount, entry.IncomeEntryID); err != nil {
		return err
	}
	for _, leg := range legs {
		if strings.EqualFold(strings.TrimSpace(leg.MarginMode), "isolated") {
			if err := applyIsolatedIncomeLeg(ctx, tx, "venue_wallet_states", "venue_id", owner.VenueID, owner.VenueID, leg); err != nil {
				return err
			}
			if err := applyIsolatedIncomeLeg(ctx, tx, "portfolios", "portfolio_id", owner.PortfolioID, owner.VenueID, leg); err != nil {
				return err
			}
		}
	}
	return nil
}

func lockIncomePortfolio(ctx context.Context, tx *sql.Tx, portfolioID int64) error {
	var lockedID int64
	if err := tx.QueryRowContext(ctx, `SELECT portfolio_id FROM portfolios WHERE portfolio_id = $1 FOR UPDATE`, portfolioID).Scan(&lockedID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("lock Income Portfolio: %w", ErrNotFound)
		}
		return fmt.Errorf("lock Income Portfolio: %w", err)
	}
	return nil
}

func updateIncomeWalletAggregate(
	ctx context.Context,
	tx *sql.Tx,
	table string,
	idColumn string,
	id int64,
	appliedAmount string,
	crossAmount string,
	incomeEntryID int64,
) error {
	if (table != "venue_wallet_states" && table != "portfolios") ||
		(idColumn != "venue_id" && idColumn != "portfolio_id") {
		return fmt.Errorf("invalid Income wallet aggregate target")
	}
	if incomeEntryID <= 0 {
		return fmt.Errorf("income_entry_id must be positive")
	}
	query := fmt.Sprintf(`
		UPDATE %s
		SET total_value = (total_value + $1::numeric(38,18))::numeric(38,18),
		    wallet_balance = (wallet_balance + $1::numeric(38,18))::numeric(38,18),
		    available_balance = (available_balance + $2::numeric(38,18))::numeric(38,18),
		    snapshot_json = jsonb_set(
		        jsonb_set(
		            jsonb_set(
		                jsonb_set(
		                    jsonb_set(
		                        jsonb_set(
		                            snapshot_json,
		                            '{futures,wallet_balance}',
		                            to_jsonb((COALESCE((snapshot_json #>> '{futures,wallet_balance}')::numeric, wallet_balance) + $1::numeric(38,18))::numeric(38,18)),
		                            true
		                        ),
		                        '{futures,available_balance}',
		                        to_jsonb((COALESCE((snapshot_json #>> '{futures,available_balance}')::numeric, available_balance) + $2::numeric(38,18))::numeric(38,18)),
		                        true
		                    ),
		                    '{futures,margin_balance}',
		                    to_jsonb((COALESCE((snapshot_json #>> '{futures,margin_balance}')::numeric, wallet_balance) + $1::numeric(38,18))::numeric(38,18)),
		                    true
		                ),
		                '{futures,total_margin_balance}',
		                to_jsonb((COALESCE((snapshot_json #>> '{futures,total_margin_balance}')::numeric, wallet_balance) + $1::numeric(38,18))::numeric(38,18)),
		                true
		            ),
		            '{futures,total_cross_wallet_balance}',
		            to_jsonb(((snapshot_json #>> '{futures,total_cross_wallet_balance}')::numeric
		                + $2::numeric(38,18))::numeric(38,18)),
		            true
		        ),
		        '{futures,last_applied_income_entry_id}',
		        to_jsonb(GREATEST(
		            COALESCE((snapshot_json #>> '{futures,last_applied_income_entry_id}')::bigint, 0),
		            $4::bigint
		        )),
		        true
		    ),
		    updated_at = NOW()
		WHERE %s = $3
		  AND jsonb_typeof(snapshot_json #> '{futures,total_cross_wallet_balance}') = 'number'`, table, idColumn)
	result, err := tx.ExecContext(ctx, query, appliedAmount, crossAmount, id, incomeEntryID)
	if err != nil {
		return fmt.Errorf("update Income %s aggregate: %w", table, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count Income %s aggregate update: %w", table, err)
	}
	if rows != 1 {
		return fmt.Errorf(
			"%w: Income %s aggregate requires explicit numeric Futures total_cross_wallet_balance",
			income.ErrIntegrity,
			table,
		)
	}
	return nil
}

func applyIsolatedIncomeLeg(
	ctx context.Context,
	tx *sql.Tx,
	table string,
	idColumn string,
	id int64,
	venueID int64,
	leg income.WalletApplicationLeg,
) error {
	if (table != "venue_wallet_states" && table != "portfolios") ||
		(idColumn != "venue_id" && idColumn != "portfolio_id") ||
		venueID <= 0 || strings.ToLower(strings.TrimSpace(leg.MarginMode)) != "isolated" {
		return fmt.Errorf("invalid isolated Income wallet target")
	}
	query := fmt.Sprintf(`
		WITH matches AS (
			SELECT (position.ordinality - 1)::integer AS position_index
			FROM %s target,
			     jsonb_array_elements(COALESCE(target.snapshot_json #> '{futures,positions}', '[]'::jsonb))
			       WITH ORDINALITY AS position(value, ordinality)
			WHERE target.%s = $1
			  AND upper(position.value ->> 'symbol') = upper($2)
			  AND upper(position.value ->> 'position_side') = upper($3)
			  AND lower(btrim(position.value ->> 'margin_mode')) = 'isolated'
			  AND CASE
			        WHEN jsonb_typeof(position.value -> 'venue_id') = 'number'
			        THEN (position.value ->> 'venue_id')::bigint
			      END = $5
		), selected AS (
			SELECT MIN(position_index) AS position_index, COUNT(*) AS match_count FROM matches
		), updated AS (
			UPDATE %s target
			SET snapshot_json = jsonb_set(
				target.snapshot_json,
				ARRAY['futures', 'positions', selected.position_index::text, 'isolated_wallet'],
				to_jsonb((
					COALESCE((target.snapshot_json #>> ARRAY['futures', 'positions', selected.position_index::text, 'isolated_wallet'])::numeric, 0)
					+ $4::numeric(38,18)
				)::numeric(38,18)),
				true
			)
			FROM selected
			WHERE target.%s = $1 AND selected.match_count = 1
			RETURNING 1
		)
		SELECT selected.match_count, COUNT(updated.*)
		FROM selected LEFT JOIN updated ON true
		GROUP BY selected.match_count`, table, idColumn, table, idColumn)
	var matchCount, updateCount int
	if err := tx.QueryRowContext(ctx, query, id, leg.Symbol, leg.PositionSide, leg.AmountDecimal, venueID).Scan(&matchCount, &updateCount); err != nil {
		return fmt.Errorf("apply isolated Income leg to %s: %w", table, err)
	}
	if matchCount != 1 || updateCount != 1 {
		return fmt.Errorf("apply isolated Income leg to %s: venue_id=%d margin_mode=isolated symbol=%s position_side=%s matches=%d",
			table, venueID, leg.Symbol, leg.PositionSide, matchCount)
	}
	return nil
}

func (r *TimescaleRepository) ListAfter(
	ctx context.Context,
	sessionID string,
	afterIncomeEntryID int64,
	limit int,
) ([]income.Entry, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := r.db.QueryContext(ctx, `SELECT `+incomeEntryColumns+`
		FROM venue_income_entries
		WHERE session_id = $1
		  AND income_entry_id > $2
		ORDER BY income_entry_id
		LIMIT $3`, sessionID, afterIncomeEntryID, limit)
	if err != nil {
		return nil, fmt.Errorf("list Income after cursor: %w", err)
	}
	defer rows.Close()
	entries := make([]income.Entry, 0, limit)
	for rows.Next() {
		entry, err := scanIncomeEntry(rows)
		if err != nil {
			return nil, fmt.Errorf("scan Income delivery entry: %w", err)
		}
		if entry.Status == income.EntryPendingActual {
			break
		}
		if entry.Status != income.EntryConfirmed && entry.Status != income.EntryCalculated {
			return nil, fmt.Errorf("invalid Income delivery status %q", entry.Status)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate Income delivery entries: %w", err)
	}
	return entries, nil
}

type incomeScanner interface {
	Scan(...any) error
}

func scanIncomeEntry(scanner incomeScanner) (income.Entry, error) {
	var entry income.Entry
	var source, status string
	var externalTransactionID, exchangeAmount sql.NullString
	if err := scanner.Scan(
		&entry.IncomeEntryID, &entry.SessionID, &entry.VenueID, &entry.IncomeType, &source,
		&externalTransactionID, &entry.SettlementKey, &entry.Symbol, &entry.Asset, &entry.OccurredAt,
		&entry.CalculatedAmountDecimal, &exchangeAmount, &entry.AppliedAmountDecimal, &entry.ReconciliationDeltaDecimal,
		&entry.CalculationDetails, &entry.RawPayload, &status, &entry.CreatedAt, &entry.UpdatedAt,
	); err != nil {
		return income.Entry{}, err
	}
	entry.Source = income.Source(source)
	entry.Status = income.EntryStatus(status)
	if externalTransactionID.Valid {
		entry.ExternalTransactionID = externalTransactionID.String
	}
	if exchangeAmount.Valid {
		value := exchangeAmount.String
		entry.ExchangeAmountDecimal = &value
	}
	return entry, nil
}
