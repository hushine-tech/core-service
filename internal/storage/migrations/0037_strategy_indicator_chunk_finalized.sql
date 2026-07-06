ALTER TABLE strategy_indicator_chunks
ADD COLUMN IF NOT EXISTS finalized BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_strategy_indicator_chunks_finalized
    ON strategy_indicator_chunks (session_id, stream_key, indicator_key, finalized);
