from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import scoped_session, sessionmaker, DeclarativeBase
from coinx import config

MARKET_TABLE_NAMES = frozenset({
    'market_klines',
    'market_open_interest_hist',
    'market_taker_buy_sell_vol',
    'market_funding_rate',
    'market_tickers',
    'market_snapshots',
    'market_futures_smart_money_signal',
})


def tables_for_initialization(metadata):
    """Return transactional tables, excluding CK-owned market tables."""
    tables = list(metadata.sorted_tables)
    if getattr(config, 'MARKET_WRITE_BACKEND', 'mysql') != 'clickhouse':
        return tables
    return [table for table in tables if table.name not in MARKET_TABLE_NAMES]

# 创建数据库引擎
engine = create_engine(
    config.DATABASE_URI, 
    pool_recycle=3600, 
    pool_size=10, 
    max_overflow=20,
    pool_pre_ping=True,
    echo=False  # 设置为True可以查看生成的SQL语句
)

# 创建线程安全的会话
db_session = scoped_session(sessionmaker(autocommit=False, autoflush=False, bind=engine))

# 创建基类
class Base(DeclarativeBase):
    pass

#为了方便查询，可以将 query 属性绑定到 Base
Base.query = db_session.query_property()

def init_db():
    """初始化数据库，创建所有表"""
    # 在这里导入定义模型的所有模块，以便它们在元数据上正确注册。
    # 否则，您必须在调用 init_db() 之前先导入它们。
    
    from coinx import models
    
    Base.metadata.create_all(
        bind=engine,
        tables=tables_for_initialization(Base.metadata),
    )
    _ensure_market_open_interest_columns()
    _ensure_notification_delivery_columns()


def _ensure_market_open_interest_columns(bind=None):
    """Apply additive MySQL columns for deployments without a migration runner."""
    bind = bind or engine
    if getattr(bind.dialect, 'name', '') != 'mysql':
        return

    inspector = inspect(bind)
    if 'market_open_interest_hist' not in inspector.get_table_names():
        return
    columns = {column['name'] for column in inspector.get_columns('market_open_interest_hist')}
    if 'circulating_supply' in columns:
        return

    with bind.begin() as connection:
        connection.execute(text(
            'ALTER TABLE market_open_interest_hist '
            'ADD COLUMN circulating_supply DECIMAL(30, 8) DEFAULT NULL '
            'COMMENT \'流通供应量（Binance/CMC）\' '
            'AFTER sum_open_interest_value'
        ))


def _ensure_notification_delivery_columns(bind=None):
    """Apply additive retry columns for existing notification tables."""
    bind = bind or engine
    if getattr(bind.dialect, 'name', '') != 'mysql':
        return

    inspector = inspect(bind)
    if 'notification_deliveries' not in inspector.get_table_names():
        return
    columns = {column['name'] for column in inspector.get_columns('notification_deliveries')}
    additions = [
        (
            'attempt_count',
            "ALTER TABLE notification_deliveries ADD COLUMN attempt_count INT NOT NULL DEFAULT 1 COMMENT '已执行的投递尝试次数' AFTER delivery_status",
        ),
        (
            'retryable',
            "ALTER TABLE notification_deliveries ADD COLUMN retryable BOOLEAN NOT NULL DEFAULT FALSE COMMENT '失败后是否允许补偿重试' AFTER attempt_count",
        ),
        (
            'next_retry_at',
            "ALTER TABLE notification_deliveries ADD COLUMN next_retry_at BIGINT NULL COMMENT '下次允许重试时间戳（毫秒）' AFTER retryable",
        ),
        (
            'first_failed_at',
            "ALTER TABLE notification_deliveries ADD COLUMN first_failed_at BIGINT NULL COMMENT '首次失败时间戳（毫秒）' AFTER sent_at",
        ),
    ]
    with bind.begin() as connection:
        for name, statement in additions:
            if name not in columns:
                connection.execute(text(statement))
        indexes = {index['name'] for index in inspect(bind).get_indexes('notification_deliveries')}
        if 'idx_notification_deliveries_retry' not in indexes:
            connection.execute(text(
                'ALTER TABLE notification_deliveries '
                'ADD INDEX idx_notification_deliveries_retry '
                '(delivery_status, retryable, next_retry_at)'
            ))
        if 'idx_notification_deliveries_first_failed_at' not in indexes:
            connection.execute(text(
                'ALTER TABLE notification_deliveries '
                'ADD INDEX idx_notification_deliveries_first_failed_at '
                '(first_failed_at)'
            ))
        connection.execute(text(
            "UPDATE notification_deliveries "
            "SET attempt_count = COALESCE(attempt_count, 1), "
            "retryable = CASE WHEN delivery_status = 'failed' THEN TRUE ELSE retryable END, "
            "next_retry_at = CASE WHEN delivery_status = 'failed' AND retryable = TRUE "
            "THEN COALESCE(next_retry_at, sent_at) ELSE next_retry_at END "
            "WHERE delivery_status = 'failed'"
        ))
        connection.execute(text(
            "UPDATE notification_deliveries "
            "SET first_failed_at = sent_at "
            "WHERE delivery_status = 'failed' AND first_failed_at IS NULL"
        ))

def get_session():
    """获取一个新的会话"""
    return db_session()
