ALTER TABLE strategy_sessions
    DROP CONSTRAINT IF EXISTS chk_strategy_sessions_status;

ALTER TABLE strategy_sessions
    ADD CONSTRAINT chk_strategy_sessions_status CHECK (status IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10));

UPDATE strategy_sessions
SET status = 10
WHERE status = 8
  AND (
      error LIKE 'stop_and_close_failed:%'
      OR error LIKE '%; stop_and_close_failed:%'
  );
