-- Spot close must persist a reconciliation tombstone before returning a
-- failure response. Keep the historical terminal rows and add a pending state
-- without changing the 0001 baseline.

ALTER TABLE reconciliation_runs
    DROP CONSTRAINT IF EXISTS chk_reconciliation_runs_repair_status;

ALTER TABLE reconciliation_runs
    ADD CONSTRAINT chk_reconciliation_runs_repair_status
    CHECK (repair_status IN ('compare_only', 'pending', 'succeeded', 'failed'))
    NOT VALID;

CREATE INDEX IF NOT EXISTS idx_reconciliation_runs_pending_run_id
    ON reconciliation_runs (run_id, "time" DESC)
    WHERE repair_status = 'pending';
