-- strategy 定义以认证后的 JWT user_id 作为归属边界。
-- account -> portfolio 硬切和多机部署时，已签发 token 或迁移数据可能先于本地 users 行存在；
-- 策略保存不应因此失败，列表/归档/挂载仍由 API 层按 user_id 过滤。
ALTER TABLE strategies
    DROP CONSTRAINT IF EXISTS fk_strategies_user_id;
