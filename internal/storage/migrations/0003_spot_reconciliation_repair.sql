ALTER TABLE reconciliation_runs
    ADD COLUMN IF NOT EXISTS repair_source text DEFAULT ''::text NOT NULL,
    ADD COLUMN IF NOT EXISTS repair_status text DEFAULT 'compare_only'::text NOT NULL,
    ADD COLUMN IF NOT EXISTS repaired_identities_json jsonb DEFAULT '[]'::jsonb NOT NULL;

CREATE INDEX IF NOT EXISTS idx_reconciliation_runs_run_id
    ON reconciliation_runs (run_id, "time" DESC);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'reconciliation_runs'::regclass
          AND conname = 'chk_reconciliation_runs_repair_source'
    ) THEN
        ALTER TABLE reconciliation_runs
            ADD CONSTRAINT chk_reconciliation_runs_repair_source
            CHECK (repair_source IN ('', 'user_stream_reconnect', 'order_event', 'periodic', 'accepted_timeout', 'stop_close'))
            NOT VALID;
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'reconciliation_runs'::regclass
          AND conname = 'chk_reconciliation_runs_repair_status'
    ) THEN
        ALTER TABLE reconciliation_runs
            ADD CONSTRAINT chk_reconciliation_runs_repair_status
            CHECK (repair_status IN ('compare_only', 'succeeded', 'failed'))
            NOT VALID;
    END IF;
END
$$;
