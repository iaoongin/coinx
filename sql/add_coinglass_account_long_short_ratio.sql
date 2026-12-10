-- 为已有 MySQL 数据库补充 CoinGlass Binance 账户多空比字段。
ALTER TABLE market_coinglass_global_asset
    ADD COLUMN binance_account_long_short_ratio DECIMAL(20, 8) DEFAULT NULL COMMENT 'Binance账户多空比' AFTER avg_funding_rate;
