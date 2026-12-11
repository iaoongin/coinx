import os
import re
from pathlib import Path

from dotenv import dotenv_values

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _load_env_profiles(root_dir, environment=None):
    """Load .env plus an optional profile without overriding shell variables."""
    root = Path(root_dir)
    base_path = root / '.env'
    base_values = dotenv_values(base_path) if base_path.exists() else {}
    selected = str(
        environment
        or os.environ.get('COINX_ENV')
        or base_values.get('COINX_ENV')
        or 'local'
    ).strip().lower()
    if not re.fullmatch(r'[a-z0-9][a-z0-9_-]*', selected):
        raise ValueError('COINX_ENV must contain only lowercase letters, digits, underscores or hyphens')

    merged = {}
    for path in (base_path, root / f'.env.{selected}'):
        if path.exists():
            merged.update(dotenv_values(path))

    # Explicit process variables always win over profile files.
    for key, value in merged.items():
        if key not in os.environ and value is not None:
            os.environ[key] = str(value)
    os.environ.setdefault('COINX_ENV', selected)
    return selected


COINX_ENV = _load_env_profiles(ROOT_DIR)
DATA_DIR = os.path.join(ROOT_DIR, 'data')
LOGS_DIR = os.path.join(ROOT_DIR, 'logs')

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)


def get_env(key, default=None, type_func=None):
    val = os.getenv(key)
    if val is None:
        val = default
        if type_func is None:
            return val
    if val is not None:
        if type_func:
            try:
                if type_func == bool:
                    if isinstance(val, bool):
                        return val
                    return val.strip().lower() in ('1', 'true', 'yes', 'y', 'on')
                if type_func == list:
                    if isinstance(val, list):
                        return val
                    return [v.strip() for v in val.split(',') if v.strip()]
                return type_func(val)
            except:
                pass
        return val
    return default


_TIME_INTERVAL_PATTERN = re.compile(r'^([1-9][0-9]*)([mhd])$')
BASE_TIME_INTERVAL = '5m'
BASE_TIME_INTERVAL_MS = 5 * 60 * 1000


def interval_to_ms(interval):
    """Convert a configured interval such as ``8h`` to milliseconds."""
    normalized = str(interval).strip().lower()
    match = _TIME_INTERVAL_PATTERN.fullmatch(normalized)
    if not match:
        raise ValueError(f'Invalid time interval: {interval}')

    value = int(match.group(1))
    unit_ms = {'m': 60 * 1000, 'h': 60 * 60 * 1000, 'd': 24 * 60 * 60 * 1000}
    return value * unit_ms[match.group(2)]


def build_time_interval_specs(intervals, base_interval=BASE_TIME_INTERVAL):
    """Validate configured windows and return ``(name, milliseconds, points)``."""
    base_ms = interval_to_ms(base_interval)
    specs = []
    seen = set()
    for raw_interval in intervals or ():
        interval = str(raw_interval).strip().lower()
        duration_ms = interval_to_ms(interval)
        if duration_ms < base_ms:
            raise ValueError(f'Time interval must be at least {base_interval}: {interval}')
        if duration_ms % base_ms:
            raise ValueError(f'Time interval must be divisible by {base_interval}: {interval}')
        if interval in seen:
            continue
        seen.add(interval)
        specs.append((interval, duration_ms, duration_ms // base_ms))

    if not specs:
        raise ValueError('TIME_INTERVALS must contain at least one valid interval')
    return tuple(specs)


WEB_HOST = get_env('WEB_HOST', '0.0.0.0')
WEB_PORT = get_env('WEB_PORT', 5500, int)
WEB_DEBUG = get_env('WEB_DEBUG', False, bool)
WEB_USERNAME = get_env('WEB_USERNAME', 'admin')
WEB_PASSWORD = get_env('WEB_PASSWORD')
WEB_AUTH_DISABLED = get_env('WEB_AUTH_DISABLED', False, bool)

# JWT 认证配置
WEB_JWT_SECRET_KEY = get_env('WEB_JWT_SECRET_KEY')
WEB_JWT_ACCESS_TOKEN_EXPIRES_MINUTES = get_env('WEB_JWT_ACCESS_TOKEN_EXPIRES_MINUTES', 1440, int)
WEB_JWT_REFRESH_TOKEN_EXPIRES_DAYS = get_env('WEB_JWT_REFRESH_TOKEN_EXPIRES_DAYS', 30, int)
WEB_JWT_COOKIE_SECURE = get_env('WEB_JWT_COOKIE_SECURE', False, bool)
WEB_JWT_COOKIE_DOMAIN = get_env('WEB_JWT_COOKIE_DOMAIN')

# 定时任务总开关；关闭后不启动 APScheduler 或执行启动期首页数据补采，但仍保留任务定义供管理页展示和手动执行。
SCHEDULER_ENABLED = get_env('SCHEDULER_ENABLED', True, bool)
# When enabled, collection endpoints are read-only and only APScheduler jobs
# may fetch external market data or write collection results.
COLLECTION_SCHEDULER_ONLY = get_env('COLLECTION_SCHEDULER_ONLY', True, bool)

UPDATE_INTERVAL = get_env('UPDATE_INTERVAL', 300, int)
TIME_INTERVAL_SPECS = build_time_interval_specs(get_env(
    'TIME_INTERVALS',
    '5m,15m,30m,1h,4h,12h,24h,48h,72h,168h',
    list
))
TIME_INTERVALS = tuple(interval for interval, _duration_ms, _expected_points in TIME_INTERVAL_SPECS)
MAX_TIME_INTERVAL_MS = max(duration_ms for _interval, duration_ms, _points in TIME_INTERVAL_SPECS)
MAX_TIME_INTERVAL_HOURS = (MAX_TIME_INTERVAL_MS + 60 * 60 * 1000 - 1) // (60 * 60 * 1000)

HOMEPAGE_SERIES_REPAIR_ENABLED = get_env('HOMEPAGE_SERIES_REPAIR_ENABLED', True, bool)
HOMEPAGE_SERIES_REPAIR_PERIOD = get_env('HOMEPAGE_SERIES_REPAIR_PERIOD', '5m')
HOMEPAGE_SERIES_REPAIR_PAGE_LIMIT = get_env(
    'HOMEPAGE_SERIES_REPAIR_PAGE_LIMIT',
    500,
    int
)
HOMEPAGE_WINDOW_HEALTH_THRESHOLD = get_env('HOMEPAGE_WINDOW_HEALTH_THRESHOLD', 95, int)

HOMEPAGE_SERIES_TYPES = get_env(
    'HOMEPAGE_SERIES_TYPES',
    'klines,open_interest_hist,taker_buy_sell_vol',
    list
)

PROXY_HOST = get_env('PROXY_HOST', '127.0.0.1')
PROXY_PORT = get_env('PROXY_PORT', 7897, int)
PROXY_URL = f'http://{PROXY_HOST}:{PROXY_PORT}'
USE_PROXY = get_env('USE_PROXY', False, bool)
HTTPS_PROXY_URL = f'http://{PROXY_HOST}:{PROXY_PORT}'
USE_PROXY_POOL = get_env('USE_PROXY_POOL', False, bool)
PROXY_POOL_URLS = get_env('PROXY_POOL_URLS', '')
PROXY_POOL_STRATEGY = get_env('PROXY_POOL_STRATEGY', 'round_robin')
PROXY_POOL_FAIL_COOLDOWN_SECONDS = get_env('PROXY_POOL_FAIL_COOLDOWN_SECONDS', 30, int)

DB_TYPE = get_env('DB_TYPE', 'mysql')  # 'mysql' | 'starrocks'
DB_HOST = get_env('DB_HOST', 'mysql')
DB_PORT = get_env('DB_PORT', 3306, int)
DB_USER = get_env('DB_USER', 'coinx')
DB_PASSWORD = get_env('DB_PASSWORD', '')
DB_NAME = get_env('DB_NAME', 'coinx')
DB_CHARSET = get_env('DB_CHARSET', 'utf8mb4')

# ClickHouse read-shadow configuration. This is deliberately separate from the
# SQLAlchemy/MySQL connection. Shadow reads are disabled unless explicitly
# enabled and never affect the MySQL response path.
CLICKHOUSE_URL = get_env('CLICKHOUSE_URL')
CLICKHOUSE_DATABASE = get_env('CLICKHOUSE_DATABASE', 'coinx')
CLICKHOUSE_USER = get_env('CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = get_env('CLICKHOUSE_PASSWORD', '')
CLICKHOUSE_READ_SHADOW = get_env('CLICKHOUSE_READ_SHADOW', False, bool)
CLICKHOUSE_READ_TIMEOUT_SECONDS = get_env('CLICKHOUSE_READ_TIMEOUT_SECONDS', 120, int)
# Keep homepage requests below the Gunicorn worker timeout so the API can return a clear 504.
CLICKHOUSE_HOMEPAGE_TIMEOUT_SECONDS = get_env('CLICKHOUSE_HOMEPAGE_TIMEOUT_SECONDS', 25, int)
CLICKHOUSE_QUERY_MAX_THREADS = get_env('CLICKHOUSE_QUERY_MAX_THREADS', 2, int)
CLICKHOUSE_HOMEPAGE_MAX_WORKERS = get_env('CLICKHOUSE_HOMEPAGE_MAX_WORKERS', 2, int)
CLICKHOUSE_MAX_CONCURRENT_QUERIES = get_env('CLICKHOUSE_MAX_CONCURRENT_QUERIES', 2, int)
CLICKHOUSE_MAX_MEMORY_USAGE_BYTES = get_env('CLICKHOUSE_MAX_MEMORY_USAGE_BYTES', 0, int)
CLICKHOUSE_AGGREGATION_SYMBOL_BATCH_SIZE = get_env(
    'CLICKHOUSE_AGGREGATION_SYMBOL_BATCH_SIZE',
    32,
    int,
)


_VALID_MARKET_BACKENDS = ('mysql', 'clickhouse')


def _normalise_market_backend(value, variable_name):
    value = str(value).strip().lower()
    if value not in _VALID_MARKET_BACKENDS:
        choices = ', '.join(repr(item) for item in _VALID_MARKET_BACKENDS)
        raise ValueError(f"{variable_name} must be one of {choices}")
    return value


def resolve_market_backends(
    market_backend=None,
    read_backend=None,
    market_write_backend=None,
):
    """Resolve the unified market backend and optional compatibility overrides.

    MARKET_BACKEND is the normal production switch. The two legacy names
    remain useful for running separate MySQL/ClickHouse instances during a
    migration, so an explicitly supplied legacy value takes precedence over
    the unified value for that direction only.
    """
    unified = _normalise_market_backend(
        'mysql' if market_backend is None else market_backend,
        'MARKET_BACKEND',
    )
    read = _normalise_market_backend(
        unified if read_backend is None else read_backend,
        'READ_BACKEND',
    )
    write = _normalise_market_backend(
        unified if market_write_backend is None else market_write_backend,
        'MARKET_WRITE_BACKEND',
    )
    return unified, read, write


# DB_TYPE remains the control-plane database selection. Market data can use a
# single backend switch while the legacy read/write variables remain explicit
# per-direction overrides for dual-instance verification and rollback.
MARKET_BACKEND, READ_BACKEND, MARKET_WRITE_BACKEND = resolve_market_backends(
    os.getenv('MARKET_BACKEND'),
    os.getenv('READ_BACKEND'),
    os.getenv('MARKET_WRITE_BACKEND'),
)
CLICKHOUSE_WRITE_TIMEOUT_SECONDS = get_env('CLICKHOUSE_WRITE_TIMEOUT_SECONDS', 120, int)
CLICKHOUSE_WRITE_RETRIES = get_env('CLICKHOUSE_WRITE_RETRIES', 3, int)
CLICKHOUSE_WRITE_BATCH_SIZE = get_env('CLICKHOUSE_WRITE_BATCH_SIZE', 500, int)

if DB_TYPE == 'starrocks':
    SR_HOST = get_env('SR_HOST', DB_HOST)
    SR_PORT = get_env('SR_PORT', 9030, int)
    SR_USER = get_env('SR_USER', DB_USER)
    SR_PASSWORD = get_env('SR_PASSWORD', DB_PASSWORD)
    SR_DB = get_env('SR_DB', DB_NAME)
    DATABASE_URI = f"mysql+pymysql://{SR_USER}:{SR_PASSWORD}@{SR_HOST}:{SR_PORT}/{SR_DB}?charset={DB_CHARSET}"
else:
    DATABASE_URI = f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}?charset={DB_CHARSET}"

BINANCE_BASE_URL = get_env('BINANCE_BASE_URL', 'https://fapi.binance.com')
# Binance App futures market deep-link prefix used in notification messages.
BINANCE_APP_MARKET_URL_PREFIX = get_env(
    'BINANCE_APP_MARKET_URL_PREFIX',
    'bnc://app.binance.com/markets/marketsDetail?at=futures&symbol=',
)
# Binance website BAPI base URL; separate from the Futures REST API host above.
BINANCE_WEB_BASE_URL = get_env('BINANCE_WEB_BASE_URL')
if not BINANCE_WEB_BASE_URL:
    # Preserve custom reverse-proxy prefixes such as
    # https://proxy.example/fapi.binance.com when switching to the website BAPI.
    BINANCE_WEB_BASE_URL = BINANCE_BASE_URL.replace(
        '/fapi.binance.com',
        '/www.binance.com',
        1,
    )
    if BINANCE_WEB_BASE_URL == BINANCE_BASE_URL:
        BINANCE_WEB_BASE_URL = 'https://www.binance.com'

ENABLED_EXCHANGES = get_env('ENABLED_EXCHANGES', 'binance,okx,bybit,gate', list)
PRIMARY_PRICE_EXCHANGE = get_env('PRIMARY_PRICE_EXCHANGE', 'binance')
OKX_BASE_URL = get_env('OKX_BASE_URL', 'https://www.okx.com')
OKX_RUBIK_MIN_INTERVAL_MS = get_env('OKX_RUBIK_MIN_INTERVAL_MS', 500, int)
OKX_429_RETRY_FALLBACK_SECONDS = get_env('OKX_429_RETRY_FALLBACK_SECONDS', 5, int)
# The OKX Rubik open-interest endpoint currently returns no 5m data beyond
# roughly the most recent three days. Keep this configurable because the
# upstream retention window can change independently of the application.
OKX_OPEN_INTEREST_HISTORY_MAX_AGE_HOURS = max(
    0,
    get_env('OKX_OPEN_INTEREST_HISTORY_MAX_AGE_HOURS', 72, int),
)
# OKX Rubik contract taker-volume keeps a shorter window for 5m than for 1H.
# Keep both limits configurable because the upstream retention policy may change.
OKX_TAKER_VOLUME_5M_MAX_AGE_HOURS = max(
    0,
    get_env('OKX_TAKER_VOLUME_5M_MAX_AGE_HOURS', 48, int),
)
OKX_TAKER_VOLUME_1H_MAX_AGE_HOURS = max(
    0,
    get_env('OKX_TAKER_VOLUME_1H_MAX_AGE_HOURS', 720, int),
)
BYBIT_BASE_URL = get_env('BYBIT_BASE_URL', 'https://api.bybit.com')
BYBIT_CATEGORY = get_env('BYBIT_CATEGORY', 'linear')
GATE_BASE_URL = get_env('GATE_BASE_URL', 'https://fx-api.gateio.ws')
GATE_SETTLE = get_env('GATE_SETTLE', 'usdt')
GATE_MIN_INTERVAL_MS = get_env('GATE_MIN_INTERVAL_MS', 60, int)
GATE_403_RETRY_FALLBACK_SECONDS = get_env('GATE_403_RETRY_FALLBACK_SECONDS', 8, int)

# 币种拉取任务配置
FETCH_COINS_ENABLED = get_env('FETCH_COINS_ENABLED', True, bool)
FETCH_COINS_INTERVAL = get_env('FETCH_COINS_INTERVAL', 600, int)
FETCH_COINS_TOP_VOLUME_COUNT = get_env('FETCH_COINS_TOP_VOLUME_COUNT', 100, int)
FETCH_COINS_TOP_GAINERS_COUNT = get_env('FETCH_COINS_TOP_GAINERS_COUNT', 25, int)
FETCH_COINS_TOP_LOSERS_COUNT = get_env('FETCH_COINS_TOP_LOSERS_COUNT', 25, int)

# 跟踪币种修补任务配置
REPAIR_TRACKED_INTERVAL = get_env('REPAIR_TRACKED_INTERVAL', 300, int)
REPAIR_ROLLING_POINTS = get_env('REPAIR_ROLLING_POINTS', 5, int)
REPAIR_ROLLING_MAX_WORKERS = get_env('REPAIR_ROLLING_MAX_WORKERS', 6, int)
REPAIR_ROLLING_WRITE_BATCH_SIZE = get_env('REPAIR_ROLLING_WRITE_BATCH_SIZE', 500, int)
REPAIR_HISTORY_ENABLED = get_env('REPAIR_HISTORY_ENABLED', True, bool)
REPAIR_HISTORY_INTERVAL = get_env('REPAIR_HISTORY_INTERVAL', 3600, int)
REPAIR_HISTORY_MAX_WORKERS = get_env('REPAIR_HISTORY_MAX_WORKERS', 2, int)
REPAIR_HISTORY_WRITE_BATCH_SIZE = get_env('REPAIR_HISTORY_WRITE_BATCH_SIZE', 2000, int)
REPAIR_FLUSH_INTERVAL_SECONDS = get_env('REPAIR_FLUSH_INTERVAL_SECONDS', 10, int)
REPAIR_HISTORY_SYMBOL_BATCH_SIZE = get_env('REPAIR_HISTORY_SYMBOL_BATCH_SIZE', 20, int)
REPAIR_HISTORY_COVERAGE_HOURS = max(
    get_env('REPAIR_HISTORY_COVERAGE_HOURS', 168, int),
    MAX_TIME_INTERVAL_HOURS,
)

# 定时任务运行记录保留配置
TASK_RUN_HISTORY_RETENTION_DAYS = get_env('TASK_RUN_HISTORY_RETENTION_DAYS', 15, int)
MARKET_DATA_RETENTION_DAYS = get_env('MARKET_DATA_RETENTION_DAYS', 15, int)
TASK_RUN_STALE_TIMEOUT_SECONDS = get_env('TASK_RUN_STALE_TIMEOUT_SECONDS', 300, int)
DATA_CLEANUP_OPTIMIZE_FREE_PERCENT = get_env('DATA_CLEANUP_OPTIMIZE_FREE_PERCENT', 10, float)
DATA_CLEANUP_OPTIMIZE_DATADIR_PATH = get_env('DATA_CLEANUP_OPTIMIZE_DATADIR_PATH', '')
DATA_CLEANUP_OPTIMIZE_TMPDIR_PATH = get_env('DATA_CLEANUP_OPTIMIZE_TMPDIR_PATH', '')
DATA_CLEANUP_OPTIMIZE_RESERVE_GB = get_env('DATA_CLEANUP_OPTIMIZE_RESERVE_GB', 5, float)

# Binance Futures Smart Money list snapshot collection. Each scheduled run
# persists the complete signal/list response for every configured window.
SMART_MONEY_ENABLED = get_env('SMART_MONEY_ENABLED', True, bool)
SMART_MONEY_INTERVAL = get_env('SMART_MONEY_INTERVAL', 900, int)
SMART_MONEY_PERIOD = get_env('SMART_MONEY_PERIOD', '15m')
SMART_MONEY_TIME_RANGES = get_env('SMART_MONEY_TIME_RANGES', '30m,ALL', list)
if not SMART_MONEY_TIME_RANGES:
    SMART_MONEY_TIME_RANGES = ['30m', 'ALL']
SMART_MONEY_TIME_RANGES = list(dict.fromkeys(
    str(time_range).strip() for time_range in SMART_MONEY_TIME_RANGES if str(time_range).strip()
))
if 'ALL' not in SMART_MONEY_TIME_RANGES:
    SMART_MONEY_TIME_RANGES.append('ALL')
# Include the latest ALL-window large-net-notional Smart Money symbols in
# market-series collection.
SMART_MONEY_SCOPE_MIN_NET_NOTIONAL = get_env(
    'SMART_MONEY_SCOPE_MIN_NET_NOTIONAL', 10_000_000, float,
)
SMART_MONEY_REQUEST_TIMEOUT_SECONDS = get_env('SMART_MONEY_REQUEST_TIMEOUT_SECONDS', 20, int)
SMART_MONEY_RETENTION_DAYS = get_env('SMART_MONEY_RETENTION_DAYS', 15, int)
# Only scan this recent window when the Smart Money page needs current mark prices.
SMART_MONEY_MARK_PRICE_LOOKBACK_HOURS = get_env(
    'SMART_MONEY_MARK_PRICE_LOOKBACK_HOURS',
    6,
    int,
)

# CoinGlass global-asset snapshots. The collector fetches all configured pages
# before writing one complete snapshot batch to MySQL.
COINGLASS_GLOBAL_ASSETS_ENABLED = get_env('COINGLASS_GLOBAL_ASSETS_ENABLED', True, bool)
COINGLASS_GLOBAL_ASSETS_INTERVAL = get_env('COINGLASS_GLOBAL_ASSETS_INTERVAL', 900, int)
COINGLASS_GLOBAL_ASSETS_PAGES = get_env('COINGLASS_GLOBAL_ASSETS_PAGES', 3, int)
COINGLASS_GLOBAL_ASSETS_PAGE_SIZE = get_env('COINGLASS_GLOBAL_ASSETS_PAGE_SIZE', 100, int)
COINGLASS_GLOBAL_ASSETS_CATEGORY = get_env('COINGLASS_GLOBAL_ASSETS_CATEGORY', 'crypto')
COINGLASS_GLOBAL_ASSETS_API_URL = get_env(
    'COINGLASS_GLOBAL_ASSETS_API_URL',
    'https://capi.coinglass.com/api/home/v2/coinMarkets',
)
COINGLASS_GLOBAL_ASSETS_TIMEOUT_SECONDS = get_env(
    'COINGLASS_GLOBAL_ASSETS_TIMEOUT_SECONDS', 30, int,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_PAGE_SIZE = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_PAGE_SIZE', 10, int,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_SORT_BY = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_SORT_BY', 'oi_market_cap_ratio',
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_SORT_ORDER = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_SORT_ORDER', 'desc',
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_MARKET_CAP = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_MARKET_CAP', 3_000_000, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_OI_MARKET_CAP_RATIO = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_OI_MARKET_CAP_RATIO', 0.6, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H1_OI_CHANGE = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H1_OI_CHANGE', None, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H4_OI_CHANGE = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H4_OI_CHANGE', None, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H24_OI_CHANGE = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H24_OI_CHANGE', 20, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_ACCOUNT_LONG_SHORT_RATIO = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_ACCOUNT_LONG_SHORT_RATIO', None, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_TOP_ACCOUNT_LONG_SHORT_RATIO = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_TOP_ACCOUNT_LONG_SHORT_RATIO', None, float,
)
COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_TOP_POSITION_LONG_SHORT_RATIO = get_env(
    'COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_TOP_POSITION_LONG_SHORT_RATIO', None, float,
)
# 资金费率配置
FUNDING_RATE_COLLECT_ENABLED = get_env('FUNDING_RATE_COLLECT_ENABLED', True, bool)
FUNDING_RATE_ABNORMAL_THRESHOLD = get_env(
    'FUNDING_RATE_ABNORMAL_THRESHOLD',
    0.001,  # 0.1%
    float
)

# 通知配置。渠道 URL 加密存入数据库，主密钥只保存在部署环境中。
NOTIFICATIONS_ENABLED = get_env('NOTIFICATIONS_ENABLED', False, bool)
NOTIFICATION_ENCRYPTION_KEY = get_env('NOTIFICATION_ENCRYPTION_KEY')
NOTIFICATION_ENCRYPTION_KEY_VERSION = get_env('NOTIFICATION_ENCRYPTION_KEY_VERSION', 'v1')
NOTIFICATION_TIMEOUT_SECONDS = get_env('NOTIFICATION_TIMEOUT_SECONDS', 5, int)
NOTIFICATION_RETRY_ENABLED = get_env('NOTIFICATION_RETRY_ENABLED', True, bool)
NOTIFICATION_RETRY_INTERVAL_SECONDS = get_env(
    'NOTIFICATION_RETRY_INTERVAL_SECONDS', 30, int,
)
NOTIFICATION_RETRY_MAX_ATTEMPTS = get_env('NOTIFICATION_RETRY_MAX_ATTEMPTS', 5, int)
NOTIFICATION_RETRY_IMMEDIATE_ATTEMPTS = get_env(
    'NOTIFICATION_RETRY_IMMEDIATE_ATTEMPTS', 3, int,
)
NOTIFICATION_RETRY_IMMEDIATE_BACKOFF_SECONDS = get_env(
    'NOTIFICATION_RETRY_IMMEDIATE_BACKOFF_SECONDS', 2, int,
)
NOTIFICATION_RETRY_IMMEDIATE_MAX_BACKOFF_SECONDS = get_env(
    'NOTIFICATION_RETRY_IMMEDIATE_MAX_BACKOFF_SECONDS', 15, int,
)
NOTIFICATION_RETRY_BACKOFF_SECONDS = get_env(
    'NOTIFICATION_RETRY_BACKOFF_SECONDS', 30, int,
)
NOTIFICATION_RETRY_MAX_BACKOFF_SECONDS = get_env(
    'NOTIFICATION_RETRY_MAX_BACKOFF_SECONDS', 900, int,
)
NOTIFICATION_RETRY_BATCH_SIZE = get_env('NOTIFICATION_RETRY_BATCH_SIZE', 50, int)
NOTIFICATION_RETRY_MAX_AGE_SECONDS = get_env(
    'NOTIFICATION_RETRY_MAX_AGE_SECONDS', 1800, int,
)

# RSS 订阅监控。订阅源和文章保存在数据库，monitor_enabled 由管理页面单独控制推送。
RSS_ENABLED = get_env('RSS_ENABLED', True, bool)
RSS_POLL_INTERVAL = get_env('RSS_POLL_INTERVAL', 600, int)
RSS_REQUEST_TIMEOUT_SECONDS = get_env('RSS_REQUEST_TIMEOUT_SECONDS', 20, int)
RSS_USER_AGENT = get_env('RSS_USER_AGENT', 'CoinX RSS Monitor/1.0')
RSS_PROXY_BASE_URL = get_env('RSS_PROXY_BASE_URL', 'https://proxy.yffjglcms.com')
