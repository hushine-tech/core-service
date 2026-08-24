package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/order/spotclose"
)

func (r *TimescaleRepository) ReadOrderState(ctx context.Context, route adapter.Route, symbol, exchangeOrderID string) (adapter.OrderState, error) {
	var state adapter.OrderState
	var statusCode int16
	var origQtyDecimal, executedQtyDecimal, remainingQtyDecimal, avgPriceDecimal string
	var priceDecimal, cumulativeQuoteQtyDecimal sql.NullString
	err := r.db.QueryRowContext(ctx, `
		SELECT o.exchange_order_id, COALESCE(o.client_order_id,''), i.symbol,
		       o.status, o.orig_qty::text, o.executed_qty::text,
		       o.remaining_qty::text, o.avg_price::text,
		       o.price::text, o.cumulative_quote_qty::text,
		       o.updated_at
		FROM orders AS o
		JOIN order_intents AS i ON i.intent_id=o.intent_id
		WHERE i.venue_id=$1 AND i.exchange=$2 AND i.environment=$3 AND i.market=$4
		  AND UPPER(i.symbol)=UPPER($5) AND o.exchange_order_id=$6
		ORDER BY o.updated_at DESC, o.time DESC
		LIMIT 1`,
		route.VenueID, int16(route.Exchange), int16(route.Environment), int16(route.Market),
		strings.TrimSpace(symbol), strings.TrimSpace(exchangeOrderID),
	).Scan(
		&state.ExchangeOrderID, &state.ClientOrderID, &state.Symbol, &statusCode,
		&origQtyDecimal, &executedQtyDecimal, &remainingQtyDecimal,
		&avgPriceDecimal, &priceDecimal, &cumulativeQuoteQtyDecimal,
		&state.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return adapter.OrderState{}, spotclose.ErrOperationNotFound
	}
	if err != nil {
		return adapter.OrderState{}, fmt.Errorf("read durable order state: %w", err)
	}
	var exact Order
	if err := assignOrderDecimals(&exact, origQtyDecimal, executedQtyDecimal, remainingQtyDecimal, avgPriceDecimal, priceDecimal, cumulativeQuoteQtyDecimal); err != nil {
		return adapter.OrderState{}, fmt.Errorf("read durable order state exact decimals: %w", err)
	}
	state.OrigQtyDecimal = exact.OrigQtyDecimal
	state.ExecutedQtyDecimal = exact.ExecutedQtyDecimal
	state.RemainingQtyDecimal = exact.RemainingQtyDecimal
	state.AvgPriceDecimal = exact.AvgPriceDecimal
	state.PriceDecimal = exact.PriceDecimal
	state.CumulativeQuoteQtyDecimal = exact.CumulativeQuoteQtyDecimal
	state.Status = orderStatusText(statusCode)
	return state, nil
}

func (r *TimescaleRepository) CreateOrLoadOperation(ctx context.Context, operation spotclose.Operation) (spotclose.Operation, bool, error) {
	if r == nil || r.db == nil {
		return spotclose.Operation{}, false, errors.New("Spot close order repository is unavailable")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return spotclose.Operation{}, false, fmt.Errorf("begin Spot close operation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `
		INSERT INTO spot_close_operations (
			session_id, operation_id, user_id, portfolio_id, strategy_id,
			request_hash, phase, status
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (session_id, operation_id) DO NOTHING`,
		operation.Owner.SessionID, operation.Owner.OperationID, operation.UserID,
		operation.PortfolioID, operation.StrategyID, operation.RequestHash,
		nonEmptySpotClose(operation.Phase, spotclose.StatusPlanning),
		nonEmptySpotClose(operation.Status, spotclose.StatusPlanning),
	)
	if err != nil {
		return spotclose.Operation{}, false, fmt.Errorf("insert Spot close operation: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return spotclose.Operation{}, false, fmt.Errorf("count Spot close operation insert: %w", err)
	}
	created := rows == 1
	if created {
		for _, target := range operation.Targets {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO spot_close_targets (
					session_id, operation_id, venue_id, exchange, market,
					symbol, base_asset, status
				) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
				operation.Owner.SessionID, operation.Owner.OperationID,
				target.Target.VenueID, int16(target.Target.Exchange), int16(target.Target.Market),
				strings.ToUpper(strings.TrimSpace(target.Target.Symbol)), strings.ToUpper(strings.TrimSpace(target.BaseAsset)),
				nonEmptySpotClose(target.Status, spotclose.StatusPlanning),
			); err != nil {
				return spotclose.Operation{}, false, fmt.Errorf("insert Spot close target: %w", err)
			}
		}
	}
	loaded, err := loadSpotCloseOperationTx(ctx, tx, operation.Owner)
	if err != nil {
		return spotclose.Operation{}, false, err
	}
	if loaded.UserID != operation.UserID || loaded.PortfolioID != operation.PortfolioID || loaded.StrategyID != operation.StrategyID || loaded.RequestHash != operation.RequestHash {
		return spotclose.Operation{}, false, spotclose.ErrOperationConflict
	}
	if err := tx.Commit(); err != nil {
		return spotclose.Operation{}, false, fmt.Errorf("commit Spot close operation: %w", err)
	}
	return loaded, created, nil
}

func loadSpotCloseOperationTx(ctx context.Context, tx *sql.Tx, owner spotclose.Owner) (spotclose.Operation, error) {
	var operation spotclose.Operation
	var finalJSON []byte
	operation.Owner = owner
	err := tx.QueryRowContext(ctx, `
		SELECT user_id, portfolio_id, strategy_id, request_hash, phase, status,
		       failure_code, reconciliation_run_id, reconciliation_required,
		       COALESCE(final_response_json, 'null'::jsonb)
		FROM spot_close_operations
		WHERE session_id=$1 AND operation_id=$2
		FOR UPDATE`, owner.SessionID, owner.OperationID).Scan(
		&operation.UserID, &operation.PortfolioID, &operation.StrategyID,
		&operation.RequestHash, &operation.Phase, &operation.Status,
		&operation.FailureCode, &operation.ReconciliationRunID,
		&operation.ReconciliationRequired, &finalJSON,
	)
	if err == sql.ErrNoRows {
		return spotclose.Operation{}, spotclose.ErrOperationNotFound
	}
	if err != nil {
		return spotclose.Operation{}, fmt.Errorf("load Spot close operation: %w", err)
	}
	if string(finalJSON) != "null" {
		var result spotclose.Result
		if err := json.Unmarshal(finalJSON, &result); err != nil {
			return spotclose.Operation{}, fmt.Errorf("decode Spot close final response: %w", err)
		}
		operation.FinalResult = &result
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT venue_id, exchange, market, symbol, base_asset,
		       COALESCE(planned_qty::text, ''), status, code, message,
		       intent_id, client_order_id, attempt_id, order_id,
		       exchange_order_id, lease_generation
		FROM spot_close_targets
		WHERE session_id=$1 AND operation_id=$2
		ORDER BY venue_id, exchange, market, base_asset`, owner.SessionID, owner.OperationID)
	if err != nil {
		return spotclose.Operation{}, fmt.Errorf("list Spot close targets: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var target spotclose.TargetPlan
		var exchange, market int16
		if err := rows.Scan(
			&target.Target.VenueID, &exchange, &market, &target.Target.Symbol, &target.BaseAsset,
			&target.PlannedQtyDecimal, &target.Status, &target.Code, &target.Message,
			&target.IntentID, &target.ClientOrderID, &target.AttemptID, &target.OrderID,
			&target.ExchangeOrderID, &target.LeaseGeneration,
		); err != nil {
			return spotclose.Operation{}, fmt.Errorf("scan Spot close target: %w", err)
		}
		target.Target.Exchange = domain.Exchange(exchange)
		target.Target.Market = domain.Market(market)
		operation.Targets = append(operation.Targets, target)
	}
	if err := rows.Err(); err != nil {
		return spotclose.Operation{}, fmt.Errorf("iterate Spot close targets: %w", err)
	}
	return operation, nil
}

func (r *TimescaleRepository) AcquireLeases(ctx context.Context, owner spotclose.Owner, keys []spotclose.LeaseKey, expiresAt time.Time) ([]spotclose.Lease, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("Spot close order repository is unavailable")
	}
	keys = append([]spotclose.LeaseKey(nil), keys...)
	sort.Slice(keys, func(i, j int) bool { return lessSpotCloseLeaseKey(keys[i], keys[j]) })
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return nil, fmt.Errorf("begin Spot close lease acquisition: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	leases := make([]spotclose.Lease, 0, len(keys))
	for _, key := range keys {
		lease, found, err := lockSpotCloseLease(ctx, tx, key)
		if err != nil {
			return nil, err
		}
		if found {
			if lease.Owner != owner || lease.State == "blocking" {
				return nil, spotclose.ErrLeaseConflict
			}
			if !lease.ExpiresAt.After(time.Now().UTC()) {
				lease.Generation++
			}
			lease.ExpiresAt = expiresAt.UTC()
			lease.State = "active"
			if _, err := tx.ExecContext(ctx, `
				UPDATE spot_order_admission_leases
				SET generation=$5, expires_at=$6, state='active', updated_at=NOW()
				WHERE venue_id=$1 AND exchange=$2 AND market=$3 AND base_asset=$4
				  AND owner_session_id=$7 AND owner_operation_id=$8`,
				key.VenueID, int16(key.Exchange), int16(key.Market), key.BaseAsset,
				lease.Generation, lease.ExpiresAt, owner.SessionID, owner.OperationID,
			); err != nil {
				return nil, fmt.Errorf("renew Spot close lease: %w", err)
			}
		} else {
			lease = spotclose.Lease{Key: key, Owner: owner, Generation: 1, ExpiresAt: expiresAt.UTC(), State: "active"}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO spot_order_admission_leases (
					venue_id, exchange, market, base_asset,
					owner_session_id, owner_operation_id, generation, state, expires_at
				) VALUES ($1,$2,$3,$4,$5,$6,$7,'active',$8)`,
				key.VenueID, int16(key.Exchange), int16(key.Market), key.BaseAsset,
				owner.SessionID, owner.OperationID, lease.Generation, lease.ExpiresAt,
			); err != nil {
				return nil, fmt.Errorf("insert Spot close lease: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE spot_close_targets
			SET lease_generation=$7, updated_at=NOW()
			WHERE session_id=$1 AND operation_id=$2 AND venue_id=$3
			  AND exchange=$4 AND market=$5 AND base_asset=$6`,
			owner.SessionID, owner.OperationID, key.VenueID,
			int16(key.Exchange), int16(key.Market), key.BaseAsset, lease.Generation,
		); err != nil {
			return nil, fmt.Errorf("bind Spot close target lease generation: %w", err)
		}
		leases = append(leases, lease)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit Spot close lease acquisition: %w", err)
	}
	return leases, nil
}

func lockSpotCloseLease(ctx context.Context, tx *sql.Tx, key spotclose.LeaseKey) (spotclose.Lease, bool, error) {
	var lease spotclose.Lease
	lease.Key = key
	err := tx.QueryRowContext(ctx, `
		SELECT owner_session_id, owner_operation_id, generation, state, expires_at
		FROM spot_order_admission_leases
		WHERE venue_id=$1 AND exchange=$2 AND market=$3 AND base_asset=$4
		FOR UPDATE`, key.VenueID, int16(key.Exchange), int16(key.Market), key.BaseAsset).Scan(
		&lease.Owner.SessionID, &lease.Owner.OperationID, &lease.Generation, &lease.State, &lease.ExpiresAt,
	)
	if err == sql.ErrNoRows {
		return spotclose.Lease{}, false, nil
	}
	if err != nil {
		return spotclose.Lease{}, false, fmt.Errorf("lock Spot close lease: %w", err)
	}
	return lease, true, nil
}

func (r *TimescaleRepository) PersistPlan(ctx context.Context, owner spotclose.Owner, plans []spotclose.TargetPlan) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin persist Spot close plan: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, plan := range plans {
		var qty any
		if strings.TrimSpace(plan.PlannedQtyDecimal) != "" {
			qty = strings.TrimSpace(plan.PlannedQtyDecimal)
		}
		result, err := tx.ExecContext(ctx, `
			UPDATE spot_close_targets
			SET planned_qty=$7::numeric, status=$8, code=$9, message=$10,
			    intent_id=$11, client_order_id=$12, lease_generation=$13,
			    updated_at=NOW()
			WHERE session_id=$1 AND operation_id=$2 AND venue_id=$3
			  AND exchange=$4 AND market=$5 AND base_asset=$6
			  AND status IN ('planning','planned','already_closed')`,
			owner.SessionID, owner.OperationID, plan.Target.VenueID,
			int16(plan.Target.Exchange), int16(plan.Target.Market), plan.BaseAsset,
			qty, databaseTargetStatus(plan.Status), plan.Code, plan.Message,
			plan.IntentID, plan.ClientOrderID, plan.LeaseGeneration,
		)
		if err != nil {
			return fmt.Errorf("persist Spot close target plan: %w", err)
		}
		// A concurrent retry may already have claimed this durable target. The
		// guarded UPDATE must never move sending/submitted/terminal back to planned.
		_, _ = result.RowsAffected()
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE spot_close_operations
		SET phase='planned', status='planned', updated_at=NOW()
		WHERE session_id=$1 AND operation_id=$2
		  AND final_response_json IS NULL
		  AND status IN ('planning','planned')`, owner.SessionID, owner.OperationID); err != nil {
		return fmt.Errorf("mark Spot close operation planned: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit Spot close plan: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) ClaimTarget(ctx context.Context, owner spotclose.Owner, key spotclose.LeaseKey) (spotclose.TargetPlan, error) {
	result, err := r.db.ExecContext(ctx, `
		UPDATE spot_close_targets
		SET status='sending', updated_at=NOW()
		WHERE session_id=$1 AND operation_id=$2 AND venue_id=$3
		  AND exchange=$4 AND market=$5 AND base_asset=$6 AND status='planned'`,
		owner.SessionID, owner.OperationID, key.VenueID, int16(key.Exchange), int16(key.Market), key.BaseAsset,
	)
	if err != nil {
		return spotclose.TargetPlan{}, fmt.Errorf("claim Spot close target: %w", err)
	}
	if count, _ := result.RowsAffected(); count == 0 {
		return spotclose.TargetPlan{}, spotclose.ErrTargetNotClaimable
	}
	return r.loadSpotCloseTarget(ctx, owner, key)
}

func (r *TimescaleRepository) ResetTargetForRetry(ctx context.Context, owner spotclose.Owner, lease spotclose.Lease) error {
	result, err := r.db.ExecContext(ctx, `
		UPDATE spot_close_targets AS target
		SET status='planned', attempt_id='', order_id='', exchange_order_id='',
		    lease_generation=$7, last_recovery_fact=jsonb_build_object('status','authoritative_absence'),
		    updated_at=NOW()
		FROM spot_order_admission_leases AS admission
		WHERE target.session_id=$1 AND target.operation_id=$2
		  AND target.venue_id=$3 AND target.exchange=$4 AND target.market=$5
		  AND target.base_asset=$6
		  AND target.status IN ('sending','submitted','recovery_pending','failed')
		  AND admission.venue_id=target.venue_id
		  AND admission.exchange=target.exchange
		  AND admission.market=target.market
		  AND admission.base_asset=target.base_asset
		  AND admission.owner_session_id=$1 AND admission.owner_operation_id=$2
		  AND admission.generation=$7 AND admission.state='active'`,
		owner.SessionID, owner.OperationID, lease.Key.VenueID,
		int16(lease.Key.Exchange), int16(lease.Key.Market), lease.Key.BaseAsset, lease.Generation,
	)
	if err != nil {
		return fmt.Errorf("reset Spot close target after authoritative absence: %w", err)
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return spotclose.ErrTargetNotClaimable
	}
	return nil
}

func (r *TimescaleRepository) loadSpotCloseTarget(ctx context.Context, owner spotclose.Owner, key spotclose.LeaseKey) (spotclose.TargetPlan, error) {
	var target spotclose.TargetPlan
	var exchange, market int16
	err := r.db.QueryRowContext(ctx, `
		SELECT venue_id, exchange, market, symbol, base_asset,
		       COALESCE(planned_qty::text, ''), status, code, message,
		       intent_id, client_order_id, attempt_id, order_id,
		       exchange_order_id, lease_generation
		FROM spot_close_targets
		WHERE session_id=$1 AND operation_id=$2 AND venue_id=$3
		  AND exchange=$4 AND market=$5 AND base_asset=$6`,
		owner.SessionID, owner.OperationID, key.VenueID, int16(key.Exchange), int16(key.Market), key.BaseAsset,
	).Scan(
		&target.Target.VenueID, &exchange, &market, &target.Target.Symbol, &target.BaseAsset,
		&target.PlannedQtyDecimal, &target.Status, &target.Code, &target.Message,
		&target.IntentID, &target.ClientOrderID, &target.AttemptID, &target.OrderID,
		&target.ExchangeOrderID, &target.LeaseGeneration,
	)
	if err == sql.ErrNoRows {
		return spotclose.TargetPlan{}, spotclose.ErrOperationNotFound
	}
	if err != nil {
		return spotclose.TargetPlan{}, fmt.Errorf("load Spot close target: %w", err)
	}
	target.Target.Exchange = domain.Exchange(exchange)
	target.Target.Market = domain.Market(market)
	return target, nil
}

func (r *TimescaleRepository) RecordSubmission(ctx context.Context, owner spotclose.Owner, key spotclose.LeaseKey, submission spotclose.Submission) error {
	result, err := r.db.ExecContext(ctx, `
		UPDATE spot_close_targets
		SET status='submitted', attempt_id=$7, order_id=$8,
		    exchange_order_id=$9, last_recovery_fact=jsonb_build_object('status',$10),
		    updated_at=NOW()
		WHERE session_id=$1 AND operation_id=$2 AND venue_id=$3
		  AND exchange=$4 AND market=$5 AND base_asset=$6
		  AND status IN ('sending','submitted','recovery_pending')`,
		owner.SessionID, owner.OperationID, key.VenueID, int16(key.Exchange), int16(key.Market), key.BaseAsset,
		submission.AttemptID, submission.OrderID, submission.ExchangeOrderID, submission.Status,
	)
	if err != nil {
		return fmt.Errorf("record Spot close submission: %w", err)
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return spotclose.ErrOperationNotFound
	}
	return nil
}

func (r *TimescaleRepository) RecordTargetResult(ctx context.Context, owner spotclose.Owner, target spotclose.TargetResult) error {
	status := databaseTargetStatus(target.Status)
	result, err := r.db.ExecContext(ctx, `
		UPDATE spot_close_targets
		SET status=$7, code=$8, message=$9,
		    order_id=COALESCE(NULLIF($10,''), order_id), updated_at=NOW()
		WHERE session_id=$1 AND operation_id=$2 AND venue_id=$3
		  AND exchange=$4 AND market=$5 AND base_asset=$6`,
		owner.SessionID, owner.OperationID, target.Target.VenueID,
		int16(target.Target.Exchange), int16(target.Target.Market), target.BaseAsset,
		status, target.Code, target.Message, target.OrderID,
	)
	if err != nil {
		return fmt.Errorf("record Spot close target result: %w", err)
	}
	if count, _ := result.RowsAffected(); count != 1 {
		return spotclose.ErrOperationNotFound
	}
	return nil
}

func (r *TimescaleRepository) CompleteOperation(ctx context.Context, owner spotclose.Owner, result spotclose.Result) error {
	body, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("encode Spot close result: %w", err)
	}
	phase := result.Status
	if phase == "" {
		phase = spotclose.ResultStopFailed
	}
	update, err := r.db.ExecContext(ctx, `
		UPDATE spot_close_operations
		SET phase=$3, status=$4, failure_code=$5,
		    reconciliation_run_id=$6, reconciliation_required=$7,
		    final_response_json=$8::jsonb, updated_at=NOW()
		WHERE session_id=$1 AND operation_id=$2`,
		owner.SessionID, owner.OperationID, phase, result.Status, result.Code,
		result.ReconciliationRunID, result.ReconciliationRequired, string(body),
	)
	if err != nil {
		return fmt.Errorf("complete Spot close operation: %w", err)
	}
	if count, _ := update.RowsAffected(); count != 1 {
		return spotclose.ErrOperationNotFound
	}
	return nil
}

func (r *TimescaleRepository) ReleaseLeases(ctx context.Context, owner spotclose.Owner, leases []spotclose.Lease) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin release Spot close leases: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, lease := range leases {
		result, err := tx.ExecContext(ctx, `
			DELETE FROM spot_order_admission_leases
			WHERE venue_id=$1 AND exchange=$2 AND market=$3 AND base_asset=$4
			  AND owner_session_id=$5 AND owner_operation_id=$6
			  AND generation=$7`,
			lease.Key.VenueID, int16(lease.Key.Exchange), int16(lease.Key.Market), lease.Key.BaseAsset,
			owner.SessionID, owner.OperationID, lease.Generation,
		)
		if err != nil {
			return fmt.Errorf("release Spot close lease: %w", err)
		}
		if count, _ := result.RowsAffected(); count != 1 {
			return errors.New("Spot close lease owner/generation CAS failed")
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit release Spot close leases: %w", err)
	}
	return nil
}

func (r *TimescaleRepository) BlockLeases(ctx context.Context, owner spotclose.Owner, leases []spotclose.Lease, code string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin block Spot close leases: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, lease := range leases {
		result, err := tx.ExecContext(ctx, `
			UPDATE spot_order_admission_leases
			SET state='blocking', updated_at=NOW()
			WHERE venue_id=$1 AND exchange=$2 AND market=$3 AND base_asset=$4
			  AND owner_session_id=$5 AND owner_operation_id=$6 AND generation=$7`,
			lease.Key.VenueID, int16(lease.Key.Exchange), int16(lease.Key.Market), lease.Key.BaseAsset,
			owner.SessionID, owner.OperationID, lease.Generation,
		)
		if err != nil {
			return fmt.Errorf("block Spot close lease: %w", err)
		}
		if count, _ := result.RowsAffected(); count != 1 {
			return errors.New("block Spot close lease owner/generation CAS failed")
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE spot_close_operations
		SET status='stop_failed', phase='stop_failed', failure_code=$3, updated_at=NOW()
		WHERE session_id=$1 AND operation_id=$2`, owner.SessionID, owner.OperationID, code); err != nil {
		return fmt.Errorf("mark Spot close operation blocking: %w", err)
	}
	return tx.Commit()
}

func (r *TimescaleRepository) ReviewSpotOrderAdmission(ctx context.Context, req spotclose.AdmissionRequest) error {
	var owner spotclose.Owner
	var baseAsset, state string
	var generation int64
	err := r.db.QueryRowContext(ctx, `
		SELECT lease.owner_session_id, lease.owner_operation_id,
		       lease.base_asset, lease.generation, lease.state
		FROM spot_order_admission_leases AS lease
		JOIN spot_close_targets AS target
		  ON target.session_id=lease.owner_session_id
		 AND target.operation_id=lease.owner_operation_id
		 AND target.venue_id=lease.venue_id
		 AND target.exchange=lease.exchange
		 AND target.market=lease.market
		 AND target.base_asset=lease.base_asset
		WHERE lease.venue_id=$1 AND lease.exchange=$2 AND lease.market=$3
		  AND UPPER(target.symbol)=UPPER($4)`,
		req.VenueID, int16(req.Exchange), int16(req.Market), strings.TrimSpace(req.Symbol),
	).Scan(&owner.SessionID, &owner.OperationID, &baseAsset, &generation, &state)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return fmt.Errorf("review Spot close admission lease: %w", err)
	}
	if req.Owner == nil || req.Owner.Owner != owner || !strings.EqualFold(req.Owner.BaseAsset, baseAsset) || req.Owner.Generation != generation || state != "active" {
		return spotclose.ErrLeaseConflict
	}
	return nil
}

func databaseTargetStatus(status string) string {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED", "TERMINAL":
		return spotclose.StatusTerminal
	}
	status = strings.ToLower(strings.TrimSpace(status))
	switch status {
	case spotclose.StatusPlanning, spotclose.StatusPlanned, spotclose.StatusSending,
		spotclose.StatusSubmitted, spotclose.StatusRecovering, spotclose.StatusFailed,
		spotclose.StatusUnattempted, spotclose.StatusAlreadyClosed:
		return status
	default:
		return spotclose.StatusFailed
	}
}

func lessSpotCloseLeaseKey(left, right spotclose.LeaseKey) bool {
	if left.VenueID != right.VenueID {
		return left.VenueID < right.VenueID
	}
	if left.Exchange != right.Exchange {
		return left.Exchange < right.Exchange
	}
	if left.Market != right.Market {
		return left.Market < right.Market
	}
	return left.BaseAsset < right.BaseAsset
}

func nonEmptySpotClose(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
