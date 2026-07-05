-- account -> portfolio 硬切后，部分本地库可能已经存在以 JWT user_id
-- 归属的 portfolio / strategy / notification / session 数据，但 users 行缺失。
-- control-panel-service 启动 hosted runtime 时必须通过 core-service.GetUser
-- 读取 plan_code；这里补齐最小 users 行，避免 plan lookup 因历史脏数据失败。

WITH referenced_users AS (
    SELECT DISTINCT user_id FROM portfolios WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM strategies WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM strategy_sessions WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM venues WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM venue_events WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM session_venues WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM portfolio_snapshots WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM reconciliation_runs WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM notification_settings WHERE user_id > 0
    UNION
    SELECT DISTINCT user_id FROM notification_channels WHERE user_id > 0
)
INSERT INTO users (id, username, password_hash, created_at, plan_code)
SELECT
    referenced_users.user_id,
    'recovered-user-' || referenced_users.user_id::TEXT,
    '$2b$10$VteeJl9.uDrb6UW7eJLrTey2PWtBt3VF8TiLx1LeP4VFf.RKLnMLa',
    NOW(),
    'pro'
FROM referenced_users
LEFT JOIN users existing_users ON existing_users.id = referenced_users.user_id
WHERE existing_users.id IS NULL
ON CONFLICT (id) DO NOTHING;

DO $$
DECLARE
    max_user_id BIGINT;
    current_sequence_value BIGINT;
BEGIN
    SELECT MAX(id) INTO max_user_id FROM users;
    IF max_user_id IS NULL THEN
        RETURN;
    END IF;

    SELECT last_value INTO current_sequence_value FROM users_id_seq;
    PERFORM setval(
        pg_get_serial_sequence('users', 'id'),
        GREATEST(max_user_id, current_sequence_value),
        TRUE
    );
END $$;
