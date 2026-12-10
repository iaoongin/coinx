-- 为已有 MySQL 数据库补充 CoinGlass Binance 大户账户和大户持仓多空比字段。
ALTER TABLE market_coinglass_global_asset
    ADD COLUMN binance_top_account_long_short_ratio DECIMAL(20, 8) DEFAULT NULL COMMENT 'Binance大户账户多空比' AFTER binance_account_long_short_ratio,
    ADD COLUMN binance_top_position_long_short_ratio DECIMAL(20, 8) DEFAULT NULL COMMENT 'Binance大户持仓多空比' AFTER binance_top_account_long_short_ratio;
