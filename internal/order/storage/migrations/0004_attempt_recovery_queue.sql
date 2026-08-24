ALTER TABLE order_attempts
    ADD COLUMN IF NOT EXISTS recovery_started_at timestamp with time zone,
    ADD COLUMN IF NOT EXISTS next_recovery_at timestamp with time zone,
    ADD COLUMN IF NOT EXISTS recovery_deadline_at timestamp with time zone,
    ADD COLUMN IF NOT EXISTS recovery_attempts integer DEFAULT 0 NOT NULL;

CREATE INDEX IF NOT EXISTS idx_order_attempts_recovery_due
    ON order_attempts USING btree (next_recovery_at, recovery_deadline_at)
    WHERE status = 5;
