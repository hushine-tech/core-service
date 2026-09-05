ALTER TABLE order_fills
    ADD COLUMN IF NOT EXISTS execution_mark jsonb;
