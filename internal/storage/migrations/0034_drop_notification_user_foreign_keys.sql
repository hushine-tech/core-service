-- notification 行以认证后的 JWT user_id 作为归属边界。
-- account -> portfolio 硬切和多机部署时，已签发 token 或迁移数据可能先于本地 users 行存在；
-- 通知写入不应因此失败，API 鉴权仍由 quant-handler/core-service 入口保证。
ALTER TABLE notification_settings
    DROP CONSTRAINT IF EXISTS notification_settings_user_id_fkey;

ALTER TABLE notification_channels
    DROP CONSTRAINT IF EXISTS notification_channels_user_id_fkey;
