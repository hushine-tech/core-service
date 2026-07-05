-- Phase A: 一个 portfolio 唯一绑定一个 Binance api_key。
-- 约束只作用于非空 api_key（回测帐号 api_key 为空字符串，不受约束）。
-- 避免两个 portfolio 共用同一把 key 导致策略互踩、对账无法进行。

CREATE UNIQUE INDEX IF NOT EXISTS uidx_portfolios_api_key_nonempty
    ON portfolios (api_key)
    WHERE api_key <> '';
