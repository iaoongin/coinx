"""Configurable alert evaluation and Apprise delivery.

All evaluators operate on data already stored by CoinX jobs.  Notification
failures are recorded but never allowed to fail a collection or repair job.
"""
import math
import time
import threading
import unicodedata
from collections import defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from html import escape
from urllib.parse import quote, urlsplit
from zoneinfo import ZoneInfo

from sqlalchemy import func, text, update
from sqlalchemy.exc import IntegrityError

from cryptography.fernet import Fernet, InvalidToken
from coinx import config
from coinx.database import get_session
from coinx.models import (
    AlertEvaluationMetric,
    AlertEvaluationRun,
    AlertRule,
    AlertRuleChannel,
    AlertState,
    NotificationChannel,
    NotificationDelivery,
)
from coinx.repositories.funding_rate import load_latest_funding_rates
from coinx.repositories.coinglass_global_assets import load_latest_global_assets
from coinx.repositories.trade_opportunities import get_trade_opportunity_snapshot
from coinx.read_backend import get_clickhouse_repository, is_clickhouse_read
from coinx.utils import logger


EVENT_FUNDING_RATE = 'market.funding_rate.threshold'
EVENT_PRICE_VOLUME = 'market.price_volume.threshold'
EVENT_JOB_FAILURE = 'system.job.failure'
EVENT_TRADE_OPPORTUNITY = 'market.trade_opportunity.actionable'
EVENT_PRICE_OI_OUTFLOW_RETEST = 'market.price_oi_outflow.retest'
EVENT_COINGLASS_GLOBAL_ASSET = 'market.coinglass_global_asset.threshold'
TRADE_OPPORTUNITY_TRIGGER_CONFIRMATIONS = 2
TRADE_OPPORTUNITY_RECOVERY_CONFIRMATIONS = 3
TRADE_OPPORTUNITY_BETTER_ENTRY_THRESHOLD = 0.5
TRADE_OPPORTUNITY_BETTER_ENTRY_UNITS = {'r', 'atr'}
STRUCTURE_RETEST_TRIGGER_CONFIRMATIONS = 2
STRUCTURE_RETEST_RECOVERY_CONFIRMATIONS = 3
STRUCTURE_RETEST_HIGH_TIMEFRAMES = {'1h', '4h'}
STRUCTURE_RETEST_TOLERANCE_PERCENT = 0.3
STRUCTURE_RETEST_MIN_OI_INCREASE_PERCENT = 1.0
STRUCTURE_RETEST_MIN_OUTFLOW_RATIO_PERCENT = 0.5
STRUCTURE_RETEST_MIN_OUTFLOW_INCREASE_PERCENT = 20.0
PRICE_VOLUME_DEFAULT_SCOPE_LIMIT = 100
COINGLASS_ASSET_METRICS = {
    'oi_market_cap_ratio', 'h1_oi_change', 'h4_oi_change', 'h24_oi_change',
    'market_cap', 'open_interest', 'price', 'h24_price_change',
    'avg_funding_rate', 'h24_volume', 'h24_volume_change', 'h24_liquidation',
}
COINGLASS_METRIC_LABELS = {
    'oi_market_cap_ratio': '持仓/市值', 'h1_oi_change': '持仓（1h）',
    'h4_oi_change': '持仓（4h）', 'h24_oi_change': '持仓（24h）',
    'market_cap': '市值', 'open_interest': '持仓', 'price': '价格',
    'h24_price_change': '价格（24h）', 'avg_funding_rate': '资金费率',
    'h24_volume': '成交额（24h）', 'h24_volume_change': '成交额变化（24h）',
    'h24_liquidation': '爆仓（24h）',
}
COINGLASS_LONG_SHORT_FIELDS = (
    'binance_account_long_short_ratio',
    'binance_top_account_long_short_ratio',
    'binance_top_position_long_short_ratio',
)
COINGLASS_PERCENT_METRICS = {
    'h1_oi_change', 'h4_oi_change', 'h24_oi_change', 'h24_price_change',
    'avg_funding_rate', 'h24_volume_change',
}
COINGLASS_AMOUNT_METRICS = {'market_cap', 'open_interest', 'h24_volume', 'h24_liquidation'}

EVENT_SCOPE = {
    EVENT_FUNDING_RATE: 'all_market',
    EVENT_PRICE_VOLUME: 'market_rank_top',
    EVENT_JOB_FAILURE: 'system_jobs',
    EVENT_TRADE_OPPORTUNITY: 'trade_opportunities',
    EVENT_PRICE_OI_OUTFLOW_RETEST: 'structure_retests',
    EVENT_COINGLASS_GLOBAL_ASSET: 'global_assets',
}

EVALUATION_RUN_LOCK = threading.Lock()
NOTIFICATIONS_DISABLED_MESSAGE = (
    '通知总开关已关闭（NOTIFICATIONS_ENABLED=false），本次评估未执行；'
    '请在 .env 设置 NOTIFICATIONS_ENABLED=true 后重启服务。'
)
ACTIVE_EVALUATION_RUN_IDS = set()
NOTIFICATION_TIME_ZONE = ZoneInfo('Asia/Shanghai')
NOTIFICATION_RETRYABLE_STATUS = 'failed'
APPRISE_TARGET_TYPES = {
    'bark': 'Bark',
    'barks': 'Bark',
    'discord': 'Discord',
    'discords': 'Discord',
    'json': 'JSON Webhook',
    'jsons': 'JSON Webhook',
    'tgram': 'Telegram',
    'tgrams': 'Telegram',
    'wecombot': '企业微信机器人',
}


class NotificationConfigError(ValueError):
    """Raised for invalid notification configuration without exposing secrets."""


def now_ms():
    return int(time.time() * 1000)


def _evaluation_run_lock_name(run_id):
    return f'coinx_alert_evaluation_{run_id}'


def _acquire_evaluation_lease(db, name):
    if db.get_bind().dialect.name != 'mysql':
        return True, None
    connection = db.get_bind().connect()
    try:
        acquired = connection.execute(
            text('SELECT GET_LOCK(:name, 0)'), {'name': name},
        ).scalar() == 1
        if not acquired:
            connection.close()
            return False, None
        return True, connection
    except Exception:
        connection.close()
        raise


def _release_evaluation_lease(connection, name):
    if connection is None:
        return
    try:
        connection.execute(text('SELECT RELEASE_LOCK(:name)'), {'name': name})
    finally:
        connection.close()


def acquire_evaluation_run_lease(db, run_id):
    """Hold a MySQL advisory lock for an active evaluation run.

    A separate connection owns the lock because evaluator commits must not
    release its liveness lease. SQLite tests use the in-process registry.
    """
    with EVALUATION_RUN_LOCK:
        ACTIVE_EVALUATION_RUN_IDS.add(run_id)
    if db.get_bind().dialect.name != 'mysql':
        return True, None
    try:
        acquired, connection = _acquire_evaluation_lease(
            db, _evaluation_run_lock_name(run_id),
        )
        if acquired:
            return True, connection
        with EVALUATION_RUN_LOCK:
            ACTIVE_EVALUATION_RUN_IDS.discard(run_id)
        return False, None
    except Exception:
        with EVALUATION_RUN_LOCK:
            ACTIVE_EVALUATION_RUN_IDS.discard(run_id)
        raise


def release_evaluation_run_lease(run_id, connection):
    with EVALUATION_RUN_LOCK:
        ACTIVE_EVALUATION_RUN_IDS.discard(run_id)
    if connection is None:
        return
    _release_evaluation_lease(connection, _evaluation_run_lock_name(run_id))


def is_evaluation_run_active(db, run_id):
    """Check the local registry and, for MySQL, the cross-process lease."""
    with EVALUATION_RUN_LOCK:
        if run_id in ACTIVE_EVALUATION_RUN_IDS:
            return True
    if db.get_bind().dialect.name != 'mysql':
        return False
    connection = db.get_bind().connect()
    try:
        acquired = connection.execute(
            text('SELECT GET_LOCK(:name, 0)'),
            {'name': _evaluation_run_lock_name(run_id)},
        ).scalar()
        if acquired != 1:
            return True
        connection.execute(
            text('SELECT RELEASE_LOCK(:name)'),
            {'name': _evaluation_run_lock_name(run_id)},
        )
        return False
    except Exception:
        logger.warning('unable to verify alert evaluation lease: run=%s', run_id)
        return True
    finally:
        connection.close()


def format_notification_time(timestamp=None):
    """Format the delivery time in the fixed China Standard Time zone."""
    moment = datetime.fromtimestamp(
        (now_ms() if timestamp is None else timestamp) / 1000,
        tz=NOTIFICATION_TIME_ZONE,
    )
    return moment.strftime('%Y-%m-%d %H:%M:%S')


def format_signed_percent(value, precision=2):
    return f'{value * 100:+.{precision}f}%'


def format_price(value):
    if value is None:
        return '-'
    return f'{value:,.8f}'.rstrip('0').rstrip('.')


def format_trade_price(value):
    """Preserve the source precision for prices in trade notifications."""
    if value is None:
        return '-'
    try:
        decimal_value = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return '-'
    formatted = format(decimal_value, ',f')
    return formatted.rstrip('0').rstrip('.') if '.' in formatted else formatted


def format_trade_symbol(symbol):
    normalized = str(symbol or '')
    return normalized[:-4] if normalized.endswith('USDT') else normalized


def format_trade_direction(entry_state):
    return {'可做多': '🟢', '可做空': '🔴'}.get(entry_state, '')


def format_trade_index(index):
    keycap_digits = {
        1: '1️⃣', 2: '2️⃣', 3: '3️⃣', 4: '4️⃣', 5: '5️⃣',
        6: '6️⃣', 7: '7️⃣', 8: '8️⃣', 9: '9️⃣', 10: '🔟',
    }
    return keycap_digits.get(index, f'🔢 {index:02d}')


def format_trade_score(value):
    try:
        return f'{float(value):.1f}'
    except (TypeError, ValueError):
        return '-'


def format_trade_r(value):
    try:
        return f'{float(value):g}R'
    except (TypeError, ValueError):
        return '-'


def format_trade_target_distance(plan, index):
    value = plan.get(f'tp{index}_percent')
    if value is not None:
        try:
            return f'{abs(float(value)):.2f}%'
        except (TypeError, ValueError):
            pass
    entry_price = _float_or_none(plan.get('entry_price'))
    target_price = _float_or_none(plan.get(f'tp{index}'))
    if entry_price is None or target_price is None or entry_price == 0:
        return '-'
    return f'{abs(target_price - entry_price) / abs(entry_price) * 100:.2f}%'


def format_trade_targets(plan):
    return [
        f'目标{index} {format_trade_price(plan.get(f"tp{index}"))}（距离 {format_trade_target_distance(plan, index)} · {format_trade_r(plan.get(f"tp{index}_r"))}）'
        for index in range(1, 4)
    ]


def format_stop_distance(value):
    try:
        return f'{abs(float(value)):.2f}%'
    except (TypeError, ValueError):
        return '-'


def format_trade_opportunity_trigger(symbol, row, plan):
    direction = row.get('entry_state') or '-'
    direction_emoji = format_trade_direction(direction)
    symbol_label = format_trade_symbol(symbol)
    lines = [
        f'{direction_emoji} {symbol_label} · {direction}'.strip(),
        f'现价 {format_trade_price(row.get("current_price"))}',
        f'入场 {format_trade_price(plan.get("entry_price"))}',
        f'止损 {format_trade_price(plan.get("stop_loss"))}（距离 {format_stop_distance(plan.get("stop_loss_percent"))}）',
        *format_trade_targets(plan),
        '信号评分：'
        f'入场 {format_trade_score(row.get("entry_score"))} · '
        f'趋势 {format_trade_score(row.get("trend_score"))} · '
        f'时机 {format_trade_score(row.get("timing_score"))} · '
        f'风险 {format_trade_score(row.get("risk_score"))}',
    ]
    risk_reasons = [str(reason) for reason in row.get('risk_reasons') or [] if reason]
    if risk_reasons:
        lines.append(f'风险提示：{" · ".join(risk_reasons)}')
    return '\n'.join(lines)


def format_trade_opportunity_recovery(symbol, entry_state, previous, previous_plan):
    direction_emoji = format_trade_direction(entry_state)
    symbol_label = format_trade_symbol(symbol)
    return '\n'.join((
        f'{direction_emoji} {symbol_label} · 当前 {entry_state or "不满足"}'.strip(),
        f'之前入场 {format_trade_price(previous_plan.get("entry_price"))}',
        f'之前止损距离 {format_stop_distance(previous.get("stop_loss_percent"))}',
    ))


def _float_or_none(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _notifications_disabled_result():
    return {
        'status': 'disabled',
        'evaluated': 0,
        'checked': 0,
        'matched': 0,
        'sent': 0,
        'error': NOTIFICATIONS_DISABLED_MESSAGE,
        'reason': 'notifications_disabled',
    }


def _weighted_structure_value(metrics, field):
    candidates = []
    for metric in metrics:
        value = _float_or_none(metric.get(field))
        if value is None:
            continue
        weight = _float_or_none(metric.get('weight'))
        candidates.append((value, max(weight, 0.0) if weight is not None else None))
    if not candidates:
        return None
    weighted = [(value, weight) for value, weight in candidates if weight is not None]
    total_weight = sum(weight for _, weight in weighted)
    if total_weight > 0:
        return sum(value * weight for value, weight in weighted) / total_weight
    return sum(value for value, _ in candidates) / len(candidates)


def _aggregate_structure_metric(row):
    metrics = [
        item for item in row.get('exchange_scores') or []
        if isinstance(item, dict)
    ]
    metric = {
        'exchange': 'aggregated',
        'current_price': _float_or_none(row.get('current_price')) or _weighted_structure_value(metrics, 'current_price'),
        'price_change_1h': _weighted_structure_value(metrics, 'price_change_1h'),
        'oi_change_1h': _weighted_structure_value(metrics, 'oi_change_1h'),
        'flow_ratio_1h': _weighted_structure_value(metrics, 'flow_ratio_1h'),
        'previous_flow_ratio_1h': _weighted_structure_value(metrics, 'previous_flow_ratio_1h'),
    }
    for timeframe in STRUCTURE_RETEST_HIGH_TIMEFRAMES:
        field = f'previous_high_{timeframe}'
        metric[field] = _weighted_structure_value(metrics, field)
        high_metrics = [
            item for item in metrics
            if _float_or_none(item.get(field)) is not None
        ]
        if high_metrics:
            source = max(
                high_metrics,
                key=lambda item: _float_or_none(item.get('weight')) or 0.0,
            )
            metric[f'{field}_time'] = source.get(f'{field}_time')
        else:
            metric[f'{field}_time'] = None
    return metric


def _structure_retest_observation(metric, params):
    if not metric:
        return None
    high_timeframe = params['high_timeframe']
    current_price = _float_or_none(metric.get('current_price'))
    previous_high = _float_or_none(metric.get(f'previous_high_{high_timeframe}'))
    oi_change = _float_or_none(metric.get('oi_change_1h'))
    price_change = _float_or_none(metric.get('price_change_1h'))
    flow_ratio = _float_or_none(metric.get('flow_ratio_1h'))
    previous_flow_ratio = _float_or_none(metric.get('previous_flow_ratio_1h'))
    if current_price is None or previous_high in (None, 0) or oi_change is None or price_change is None:
        return None
    if flow_ratio is None or previous_flow_ratio is None:
        return None

    price_distance = (current_price - previous_high) / previous_high
    current_outflow_ratio = max(0.0, -flow_ratio)
    previous_outflow_ratio = max(0.0, -previous_flow_ratio)
    outflow_growth = (
        (current_outflow_ratio - previous_outflow_ratio) / previous_outflow_ratio
        if previous_outflow_ratio > 0 else None
    )
    tolerance = params['retest_tolerance_percent'] / 100
    minimum_oi_change = params['min_oi_increase_percent'] / 100
    minimum_outflow_ratio = params['min_outflow_ratio_percent'] / 100
    minimum_outflow_growth = params['min_outflow_increase_percent'] / 100
    matched = (
        -tolerance <= price_distance <= 0
        and price_change > 0
        and oi_change >= minimum_oi_change
        and current_outflow_ratio >= minimum_outflow_ratio
        and previous_outflow_ratio > 0
        and outflow_growth is not None
        and outflow_growth >= minimum_outflow_growth
    )
    return {
        'matched': matched,
        'high_timeframe': high_timeframe,
        'current_price': current_price,
        'previous_high': previous_high,
        'previous_high_time': metric.get(f'previous_high_{high_timeframe}_time'),
        'price_distance': price_distance,
        'price_change_1h': price_change,
        'oi_change_1h': oi_change,
        'flow_ratio_1h': flow_ratio,
        'previous_flow_ratio_1h': previous_flow_ratio,
        'current_outflow_ratio': current_outflow_ratio,
        'previous_outflow_ratio': previous_outflow_ratio,
        'outflow_growth': outflow_growth,
    }


def _format_optional_signed_percent(value):
    return '-' if value is None else format_signed_percent(value)


def format_structure_retest_trigger(symbol, observation):
    return '\n'.join((
        f'{symbol} · 反弹触及 {observation["high_timeframe"]} 前高',
        f'现价 {format_price(observation["current_price"])} · 前高 {format_price(observation["previous_high"])}'
        f'（距离 {_format_optional_signed_percent(observation["price_distance"])}）',
        f'反弹 1h {_format_optional_signed_percent(observation["price_change_1h"])}',
        f'OI 1h {_format_optional_signed_percent(observation["oi_change_1h"])}',
        f'净流出 1h {observation["current_outflow_ratio"] * 100:.2f}%'
        f' · 较前一小时 {_format_optional_signed_percent(observation["outflow_growth"])}',
    ))


def format_structure_retest_recovery(symbol, observation, previous):
    return '\n'.join((
        f'{symbol} · 前高反弹结构已失配',
        f'当前现价 {format_price(observation.get("current_price"))} · 前高 {format_price(observation.get("previous_high"))}',
        f'之前 OI 1h {_format_optional_signed_percent(previous.get("oi_change_1h"))}'
        f' · 净流出 {previous.get("current_outflow_ratio", 0) * 100:.2f}%',
    ))


def trade_entry_improvement(previous_values, entry_state, plan, threshold, unit):
    """Return the favorable entry-price change when it clears the configured threshold."""
    if threshold <= 0:
        return None
    baseline = (
        previous_values.get('_last_better_entry_values')
        or previous_values.get('_last_triggered_values')
        or previous_values
    )
    if baseline.get('entry_state') != entry_state:
        return None
    previous_plan = baseline.get('trade_plan') or {}
    previous_entry = _float_or_none(previous_plan.get('entry_price'))
    current_entry = _float_or_none(plan.get('entry_price'))
    if previous_entry is None or current_entry is None:
        return None
    if entry_state == '可做多':
        improvement = previous_entry - current_entry
    elif entry_state == '可做空':
        improvement = current_entry - previous_entry
    else:
        return None
    if improvement <= 0:
        return None
    if unit == 'r':
        stop_loss = _float_or_none(previous_plan.get('stop_loss'))
        scale = abs(previous_entry - stop_loss) if stop_loss is not None else None
    else:
        scale = _float_or_none(plan.get('atr'))
    if scale is None or scale <= 0 or improvement < threshold * scale:
        return None
    return {
        'improvement': improvement,
        'previous_values': baseline,
        'threshold': threshold,
        'unit': unit,
    }


def format_trade_opportunity_update(symbol, row, plan, update):
    previous_plan = (update['previous_values'].get('trade_plan') or {})
    unit_label = 'R' if update['unit'] == 'r' else 'ATR'
    direction = row.get('entry_state') or '-'
    direction_emoji = format_trade_direction(direction)
    symbol_label = format_trade_symbol(symbol)
    return '\n'.join((
        f'{direction_emoji} {symbol_label} · {direction} · 更优入场'.strip(),
        f'上次入场 {format_trade_price(previous_plan.get("entry_price"))} → 新入场 {format_trade_price(plan.get("entry_price"))}',
        f'改善 {format_trade_price(update["improvement"])}（阈值 {update["threshold"]:g}{unit_label}）',
        f'止损 {format_trade_price(plan.get("stop_loss"))}（距离 {format_stop_distance(plan.get("stop_loss_percent"))}）',
        *format_trade_targets(plan),
    ))


def trend_dot(value):
    return '🟢' if value >= 0 else '🔴'


def get_fernet():
    key = config.NOTIFICATION_ENCRYPTION_KEY
    if not key:
        raise NotificationConfigError('NOTIFICATION_ENCRYPTION_KEY is not configured')
    try:
        return Fernet(key.encode('utf-8') if isinstance(key, str) else key)
    except (TypeError, ValueError) as exc:
        raise NotificationConfigError('NOTIFICATION_ENCRYPTION_KEY is invalid') from exc


def encrypt_apprise_url(url):
    normalized = (url or '').strip()
    if '://' not in normalized:
        raise NotificationConfigError('invalid Apprise URL')
    return get_fernet().encrypt(normalized.encode('utf-8')).decode('utf-8')


def decrypt_apprise_url(channel):
    try:
        return get_fernet().decrypt(channel.config_encrypted.encode('utf-8')).decode('utf-8')
    except (InvalidToken, UnicodeDecodeError) as exc:
        raise NotificationConfigError('unable to decrypt notification channel') from exc


def apprise_target_type(channel):
    """Return a display-safe Apprise target name without exposing its URL."""
    try:
        scheme = urlsplit(decrypt_apprise_url(channel)).scheme.lower()
    except NotificationConfigError:
        return 'Unknown'
    return APPRISE_TARGET_TYPES.get(scheme, scheme or 'Unknown')


def format_channel_body(channel, body):
    """Preserve visual blank lines for Telegram without affecting other targets."""
    if apprise_target_type(channel) == 'Telegram':
        return body.replace('\n\n', '\n\u200b\n')
    return body


def serialize_channel(channel):
    return {
        'id': channel.id,
        'name': channel.name,
        'channel_type': channel.channel_type,
        'apprise_type': apprise_target_type(channel) if channel.channel_type == 'apprise' else None,
        'enabled': bool(channel.enabled),
        'configured': bool(channel.config_encrypted),
        'key_version': channel.key_version,
        'created_at': channel.created_at.isoformat() if channel.created_at else None,
        'updated_at': channel.updated_at.isoformat() if channel.updated_at else None,
    }


def serialize_rule(rule, channel_ids=None):
    return {
        'id': rule.id,
        'name': rule.name,
        'event_type': rule.event_type,
        'scope_type': rule.scope_type,
        'scope': rule.scope_json or {},
        'params': rule.params_json or {},
        'cooldown_seconds': rule.cooldown_seconds,
        'recovery_enabled': bool(rule.recovery_enabled),
        'enabled': bool(rule.enabled),
        'channel_ids': channel_ids if channel_ids is not None else [],
        'created_at': rule.created_at.isoformat() if rule.created_at else None,
        'updated_at': rule.updated_at.isoformat() if rule.updated_at else None,
    }


def validate_rule_payload(payload):
    payload = payload or {}
    event_type = (payload.get('event_type') or '').strip()
    expected_scope = EVENT_SCOPE.get(event_type)
    if not expected_scope:
        raise NotificationConfigError('unsupported event_type')
    scope_type = (payload.get('scope_type') or '').strip()
    if scope_type != expected_scope:
        raise NotificationConfigError('scope_type does not match event_type')

    name = (payload.get('name') or '').strip()
    if not name or len(name) > 120:
        raise NotificationConfigError('invalid rule name')
    params = payload.get('params') or {}
    if not isinstance(params, dict):
        raise NotificationConfigError('params must be an object')
    scope = payload.get('scope') or {}
    if not isinstance(scope, dict):
        raise NotificationConfigError('scope must be an object')
    try:
        cooldown_seconds = int(payload.get('cooldown_seconds', 1800))
    except (TypeError, ValueError) as exc:
        raise NotificationConfigError('invalid cooldown_seconds') from exc
    if cooldown_seconds < 0 or cooldown_seconds > 7 * 24 * 3600:
        raise NotificationConfigError('invalid cooldown_seconds')

    if event_type == EVENT_FUNDING_RATE:
        threshold = _positive_number(params.get('threshold'), 'threshold')
        direction = params.get('direction', 'absolute')
        if direction not in {'positive', 'negative', 'absolute'}:
            raise NotificationConfigError('invalid direction')
        try:
            recovery_confirmations = int(params.get('recovery_confirmations', 3))
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid recovery_confirmations') from exc
        if recovery_confirmations < 1 or recovery_confirmations > 12:
            raise NotificationConfigError('invalid recovery_confirmations')
        params = {
            'threshold': threshold,
            'direction': direction,
            'recovery_confirmations': recovery_confirmations,
        }
        scope = {}
    elif event_type == EVENT_PRICE_VOLUME:
        if params.get('period', '5m') != '5m':
            raise NotificationConfigError('only 5m period is supported')
        _positive_number(params.get('price_change_threshold'), 'price_change_threshold')
        _positive_number(params.get('volume_ratio_threshold'), 'volume_ratio_threshold')
        if params.get('direction', 'absolute') not in {'up', 'down', 'absolute'}:
            raise NotificationConfigError('invalid direction')
        rank_type = scope.get('rank_type', 'quote_volume')
        try:
            limit = int(scope.get('limit', PRICE_VOLUME_DEFAULT_SCOPE_LIMIT))
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid rank limit') from exc
        if rank_type != 'quote_volume' or limit < 1 or limit > 500:
            raise NotificationConfigError('invalid market rank scope')
        scope = {'rank_type': rank_type, 'limit': limit}
    elif event_type == EVENT_TRADE_OPPORTUNITY:
        minimum = _positive_number(params.get('min_stop_loss_percent'), 'min_stop_loss_percent')
        maximum = _positive_number(params.get('max_stop_loss_percent'), 'max_stop_loss_percent')
        if minimum > maximum:
            raise NotificationConfigError('min_stop_loss_percent must not exceed max_stop_loss_percent')
        try:
            trigger_confirmations = int(
                params.get('trigger_confirmations', TRADE_OPPORTUNITY_TRIGGER_CONFIRMATIONS),
            )
            recovery_confirmations = int(
                params.get('recovery_confirmations', TRADE_OPPORTUNITY_RECOVERY_CONFIRMATIONS),
            )
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid trade opportunity confirmation count') from exc
        if not 1 <= trigger_confirmations <= 12:
            raise NotificationConfigError('invalid trigger_confirmations')
        if not 1 <= recovery_confirmations <= 12:
            raise NotificationConfigError('invalid recovery_confirmations')
        try:
            better_entry_threshold = float(
                params.get('better_entry_threshold', TRADE_OPPORTUNITY_BETTER_ENTRY_THRESHOLD),
            )
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid better_entry_threshold') from exc
        if not 0 <= better_entry_threshold <= 10:
            raise NotificationConfigError('invalid better_entry_threshold')
        better_entry_unit = params.get('better_entry_unit', 'r')
        if better_entry_unit not in TRADE_OPPORTUNITY_BETTER_ENTRY_UNITS:
            raise NotificationConfigError('invalid better_entry_unit')
        params = {
            'min_stop_loss_percent': minimum,
            'max_stop_loss_percent': maximum,
            'trigger_confirmations': trigger_confirmations,
            'recovery_confirmations': recovery_confirmations,
            'better_entry_threshold': better_entry_threshold,
            'better_entry_unit': better_entry_unit,
        }
        scope = {}
    elif event_type == EVENT_PRICE_OI_OUTFLOW_RETEST:
        high_timeframe = params.get('high_timeframe', '1h')
        if high_timeframe not in STRUCTURE_RETEST_HIGH_TIMEFRAMES:
            raise NotificationConfigError('invalid high_timeframe')
        tolerance = _positive_number(
            params.get('retest_tolerance_percent', STRUCTURE_RETEST_TOLERANCE_PERCENT),
            'retest_tolerance_percent',
        )
        if tolerance > 10:
            raise NotificationConfigError('invalid retest_tolerance_percent')
        min_oi_increase = _positive_number(
            params.get('min_oi_increase_percent', STRUCTURE_RETEST_MIN_OI_INCREASE_PERCENT),
            'min_oi_increase_percent',
        )
        min_outflow_ratio = _positive_number(
            params.get('min_outflow_ratio_percent', STRUCTURE_RETEST_MIN_OUTFLOW_RATIO_PERCENT),
            'min_outflow_ratio_percent',
        )
        min_outflow_increase = _positive_number(
            params.get('min_outflow_increase_percent', STRUCTURE_RETEST_MIN_OUTFLOW_INCREASE_PERCENT),
            'min_outflow_increase_percent',
        )
        try:
            trigger_confirmations = int(
                params.get('trigger_confirmations', STRUCTURE_RETEST_TRIGGER_CONFIRMATIONS),
            )
            recovery_confirmations = int(
                params.get('recovery_confirmations', STRUCTURE_RETEST_RECOVERY_CONFIRMATIONS),
            )
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid structure retest confirmation count') from exc
        if not 1 <= trigger_confirmations <= 12:
            raise NotificationConfigError('invalid trigger_confirmations')
        if not 1 <= recovery_confirmations <= 12:
            raise NotificationConfigError('invalid recovery_confirmations')
        params = {
            'high_timeframe': high_timeframe,
            'retest_tolerance_percent': tolerance,
            'min_oi_increase_percent': min_oi_increase,
            'min_outflow_ratio_percent': min_outflow_ratio,
            'min_outflow_increase_percent': min_outflow_increase,
            'trigger_confirmations': trigger_confirmations,
            'recovery_confirmations': recovery_confirmations,
        }
        scope = {}
    elif event_type == EVENT_COINGLASS_GLOBAL_ASSET:
        conditions = params.get('conditions')
        legacy = conditions is None
        if legacy:
            conditions = [params]
        if not isinstance(conditions, list) or not 1 <= len(conditions) <= 12:
            raise NotificationConfigError('CoinGlass conditions must contain 1 to 12 items')
        match_mode = params.get('match_mode', 'all')
        if match_mode not in {'all', 'any'}:
            raise NotificationConfigError('invalid CoinGlass match mode')
        normalized_conditions = []
        for condition in conditions:
            if not isinstance(condition, dict):
                raise NotificationConfigError('invalid CoinGlass condition')
            metric = str(condition.get('metric', 'h24_liquidation')).strip()
            if metric not in COINGLASS_ASSET_METRICS:
                raise NotificationConfigError('invalid CoinGlass metric')
            threshold = _positive_number(condition.get('threshold'), 'threshold')
            if not math.isfinite(threshold):
                raise NotificationConfigError('invalid threshold')
            direction = condition.get('direction', 'absolute')
            if direction not in {'positive', 'negative', 'absolute'}:
                raise NotificationConfigError('invalid direction')
            normalized_conditions.append({
                'metric': metric, 'threshold': threshold, 'direction': direction,
            })
        try:
            recovery_confirmations = int(params.get('recovery_confirmations', 3))
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid recovery_confirmations') from exc
        if recovery_confirmations < 1 or recovery_confirmations > 12:
            raise NotificationConfigError('invalid recovery_confirmations')
        symbols = scope.get('symbols', [])
        if symbols is None:
            symbols = []
        if not isinstance(symbols, list) or len(symbols) > 500:
            raise NotificationConfigError('symbols must be a list with at most 500 items')
        symbols = list(dict.fromkeys(
            str(symbol).strip().upper() for symbol in symbols if str(symbol).strip()
        ))
        params = (
            {**normalized_conditions[0], 'recovery_confirmations': recovery_confirmations}
            if legacy else {
                'conditions': normalized_conditions,
                'match_mode': match_mode,
                'recovery_confirmations': recovery_confirmations,
            }
        )
        scope = {'symbols': symbols}
    else:
        job_ids = params.get('job_ids') or []
        if not isinstance(job_ids, list) or not all(isinstance(item, str) and item.strip() for item in job_ids):
            raise NotificationConfigError('job_ids must be a non-empty string list')
        try:
            failures = int(params.get('consecutive_failures', 1))
        except (TypeError, ValueError) as exc:
            raise NotificationConfigError('invalid consecutive_failures') from exc
        if failures < 1 or failures > 100:
            raise NotificationConfigError('invalid consecutive_failures')
        params = {'job_ids': [item.strip() for item in job_ids], 'consecutive_failures': failures}
        scope = {}

    return {
        'name': name,
        'event_type': event_type,
        'scope_type': scope_type,
        'scope_json': scope,
        'params_json': params,
        'cooldown_seconds': cooldown_seconds,
        'recovery_enabled': bool(payload.get('recovery_enabled', True)),
        'enabled': bool(payload.get('enabled', False)),
    }


def _positive_number(value, field):
    try:
        value = float(value)
    except (TypeError, ValueError) as exc:
        raise NotificationConfigError(f'invalid {field}') from exc
    if value <= 0:
        raise NotificationConfigError(f'invalid {field}')
    return value


def set_rule_channels(db, rule, channel_ids):
    channel_ids = channel_ids or []
    if not isinstance(channel_ids, list) or not channel_ids:
        raise NotificationConfigError('at least one channel is required')
    try:
        normalized = sorted({int(channel_id) for channel_id in channel_ids})
    except (TypeError, ValueError) as exc:
        raise NotificationConfigError('invalid channel_ids') from exc
    channels = db.query(NotificationChannel).filter(NotificationChannel.id.in_(normalized)).all()
    if len(channels) != len(normalized) or any(not channel.enabled for channel in channels):
        raise NotificationConfigError('channels must exist and be enabled')
    db.query(AlertRuleChannel).filter(AlertRuleChannel.rule_id == rule.id).delete()
    db.add_all([AlertRuleChannel(rule_id=rule.id, channel_id=channel_id) for channel_id in normalized])


def get_rule_channel_ids(db, rule_id):
    return [row.channel_id for row in db.query(AlertRuleChannel).filter(AlertRuleChannel.rule_id == rule_id).all()]


def _rule_channels(db, rule_id):
    return db.query(NotificationChannel).join(
        AlertRuleChannel, AlertRuleChannel.channel_id == NotificationChannel.id
    ).filter(
        AlertRuleChannel.rule_id == rule_id,
        NotificationChannel.enabled.is_(True),
    ).all()


def send_apprise(url, title, body, body_format=None):
    try:
        import apprise
    except ImportError as exc:
        raise RuntimeError('apprise is not installed') from exc
    notifier = apprise.Apprise()
    if not notifier.add(url):
        raise NotificationConfigError('invalid Apprise URL')
    safe_title = escape(title) if body_format == 'html' else title
    if not notifier.notify(title=safe_title, body=body, notify_type=apprise.NotifyType.INFO, body_format=body_format):
        raise RuntimeError('Apprise delivery failed')
    return True


def _is_retryable_delivery_error(error):
    if isinstance(error, NotificationConfigError):
        return False
    return 'apprise is not installed' not in str(error).lower()


def _retry_delay_seconds(attempt_count):
    base = max(int(getattr(config, 'NOTIFICATION_RETRY_BACKOFF_SECONDS', 30)), 1)
    maximum = max(int(getattr(config, 'NOTIFICATION_RETRY_MAX_BACKOFF_SECONDS', 900)), base)
    return min(base * (2 ** max(attempt_count - 1, 0)), maximum)


def _immediate_retry_delay_seconds(attempt_count):
    base = max(int(getattr(config, 'NOTIFICATION_RETRY_IMMEDIATE_BACKOFF_SECONDS', 2)), 1)
    maximum = max(
        int(getattr(config, 'NOTIFICATION_RETRY_IMMEDIATE_MAX_BACKOFF_SECONDS', 15)),
        base,
    )
    return min(base * (2 ** max(attempt_count - 1, 0)), maximum)


def _send_delivery_payload(channel, payload):
    message = payload.get('message') or {}
    title = message.get('title') or 'CoinX 通知'
    body = message.get('body') or ''
    body_html = message.get('body_html')
    if body_html is not None and apprise_target_type(channel) == 'Telegram':
        send_apprise(
            decrypt_apprise_url(channel), title,
            format_channel_body(channel, body_html), body_format='html',
        )
    else:
        send_apprise(decrypt_apprise_url(channel), title, body)


def _delivery(db, rule, channel, event_key, event_status, payload, title, body, include_time=True, html_body=None):
    timestamp = now_ms()
    body_with_time = f'{body}\n\n时间：{format_notification_time(timestamp)}' if include_time else body
    body_with_time = format_channel_body(channel, body_with_time)
    payload = dict(payload or {})
    # Keep the exact rendered content so delivery history can be audited later.
    payload['message'] = {'title': title, 'body': body_with_time}
    if html_body is not None and apprise_target_type(channel) == 'Telegram':
        payload['message']['body_html'] = format_channel_body(channel, html_body)

    retry_enabled = bool(getattr(config, 'NOTIFICATION_RETRY_ENABLED', True))
    max_attempts = max(int(getattr(config, 'NOTIFICATION_RETRY_MAX_ATTEMPTS', 5)), 1)
    immediate_attempts = min(
        max(int(getattr(config, 'NOTIFICATION_RETRY_IMMEDIATE_ATTEMPTS', 3)), 1),
        max_attempts,
    ) if retry_enabled else 1
    attempt_count = 0
    last_error = None
    delivery_status = 'failed'
    retryable = False
    while attempt_count < immediate_attempts:
        attempt_count += 1
        try:
            _send_delivery_payload(channel, payload)
            delivery_status = 'success'
            break
        except Exception as exc:  # A notification must never abort market collection.
            last_error = exc
            retryable = retry_enabled and _is_retryable_delivery_error(exc)
            logger.warning(
                '通知发送失败: channel=%s event=%s attempt=%s error=%s',
                channel.id, event_key, attempt_count, str(exc),
            )
            if not retryable or attempt_count >= immediate_attempts:
                break
            time.sleep(_immediate_retry_delay_seconds(attempt_count))

    next_retry_at = None
    if delivery_status != 'success' and retryable and attempt_count < max_attempts:
        next_retry_at = now_ms() + _retry_delay_seconds(attempt_count) * 1000
    delivery = NotificationDelivery(
        rule_id=rule.id if rule else None,
        channel_id=channel.id,
        event_key=event_key,
        event_status=event_status,
        payload_json=payload,
        delivery_status=delivery_status,
        attempt_count=attempt_count,
        retryable=retryable and delivery_status != 'success',
        next_retry_at=next_retry_at,
        error_message=str(last_error)[:500] if last_error else None,
        sent_at=timestamp,
        first_failed_at=timestamp if delivery_status == 'failed' else None,
    )
    db.add(delivery)
    return delivery


def _update_notified_states(db, state_ids, timestamp):
    if state_ids:
        db.execute(update(AlertState).where(AlertState.id.in_(state_ids)).values(
            last_notified_at=timestamp,
            updated_at=datetime.now(),
        ))


def retry_failed_notification_deliveries(session=None, limit=None, now=None):
    """Retry persisted rule deliveries without re-evaluating alert state."""
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    if not getattr(config, 'NOTIFICATION_RETRY_ENABLED', True):
        return {'status': 'disabled', 'reason': 'notification_retry_disabled', 'retried': 0, 'sent': 0}
    own_session = session is None
    db = session or get_session()
    current_time = int(now if now is not None else now_ms())
    batch_size = max(int(limit or getattr(config, 'NOTIFICATION_RETRY_BATCH_SIZE', 50)), 1)
    max_attempts = max(int(getattr(config, 'NOTIFICATION_RETRY_MAX_ATTEMPTS', 5)), 1)
    max_age_seconds = max(int(getattr(config, 'NOTIFICATION_RETRY_MAX_AGE_SECONDS', 1800)), 0)
    retry_cutoff = current_time - max_age_seconds * 1000
    retried = sent = failed = 0
    try:
        rows = db.query(NotificationDelivery).filter(
            NotificationDelivery.rule_id.isnot(None),
            NotificationDelivery.delivery_status == NOTIFICATION_RETRYABLE_STATUS,
            NotificationDelivery.retryable.is_(True),
            NotificationDelivery.attempt_count < max_attempts,
            func.coalesce(
                NotificationDelivery.first_failed_at,
                NotificationDelivery.sent_at,
            ) >= retry_cutoff,
            (
                NotificationDelivery.next_retry_at.is_(None)
                | (NotificationDelivery.next_retry_at <= current_time)
            ),
        ).order_by(
            NotificationDelivery.next_retry_at.asc(),
            NotificationDelivery.id.asc(),
        ).limit(batch_size).all()
        for delivery in rows:
            retried += 1
            channel = db.get(NotificationChannel, delivery.channel_id)
            if channel is None or not channel.enabled:
                delivery.retryable = False
                delivery.next_retry_at = None
                delivery.error_message = 'notification channel is missing or disabled'
                failed += 1
                continue
            delivery.attempt_count = int(delivery.attempt_count or 0) + 1
            delivery.sent_at = current_time
            try:
                _send_delivery_payload(channel, delivery.payload_json or {})
                delivery.delivery_status = 'success'
                delivery.retryable = False
                delivery.next_retry_at = None
                delivery.error_message = None
                sent += 1
                context = (delivery.payload_json or {}).get('_delivery_context') or {}
                _update_notified_states(db, context.get('state_ids') or [], current_time)
            except Exception as exc:
                delivery.error_message = str(exc)[:500]
                delivery.retryable = (
                    _is_retryable_delivery_error(exc)
                    and delivery.attempt_count < max_attempts
                )
                delivery.next_retry_at = (
                    current_time + _retry_delay_seconds(delivery.attempt_count) * 1000
                    if delivery.retryable else None
                )
                failed += 1
                logger.warning(
                    '通知补偿发送失败: delivery=%s channel=%s attempt=%s error=%s',
                    delivery.id, delivery.channel_id, delivery.attempt_count, str(exc),
                )
        db.commit()
        return {'status': 'success', 'retried': retried, 'sent': sent, 'failed': failed}
    except Exception:
        db.rollback()
        logger.exception('通知失败投递补偿任务失败')
        return {'status': 'error', 'retried': retried, 'sent': sent, 'failed': failed}
    finally:
        if own_session:
            db.close()


def test_channel(
    db,
    channel,
    title=None,
    body=None,
    body_format='text',
):
    title = 'CoinX 渠道测试' if title is None else title
    body = 'CoinX 通知渠道配置测试成功。' if body is None else body
    if not isinstance(title, str) or not title.strip() or len(title.strip()) > 200:
        raise NotificationConfigError('invalid test message title')
    if not isinstance(body, str) or not body or len(body) > 10000:
        raise NotificationConfigError('invalid test message body')
    body_format = 'text' if body_format is None else body_format
    if not isinstance(body_format, str) or body_format not in {'text', 'html'}:
        raise NotificationConfigError('invalid test message format')
    if body_format == 'html' and apprise_target_type(channel) != 'Telegram':
        raise NotificationConfigError('HTML test messages require a Telegram channel')
    payload = {
        'kind': 'channel_test',
        'channel_name': channel.name,
        'body_format': body_format,
    }
    return _delivery(
        db, None, channel, f'channel:{channel.id}|test', 'test', payload,
        title.strip(), body, html_body=body if body_format == 'html' else None,
    )


def _insert_alert_states_ignore_conflicts(db, records):
    """Create missing alert states in one statement without overwriting a peer."""
    if not records:
        return
    dialect = db.get_bind().dialect.name
    if dialect == 'mysql':
        from sqlalchemy.dialects.mysql import insert
        statement = insert(AlertState).values(records).prefix_with('IGNORE')
    elif dialect == 'sqlite':
        from sqlalchemy.dialects.sqlite import insert
        statement = insert(AlertState).values(records).on_conflict_do_nothing(
            index_elements=('rule_id', 'subject_key', 'dimension_key'),
        )
    elif dialect == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
        statement = insert(AlertState).values(records).on_conflict_do_nothing(
            index_elements=('rule_id', 'subject_key', 'dimension_key'),
        )
    else:
        for record in records:
            try:
                with db.begin_nested():
                    db.add(AlertState(**record))
                    db.flush()
            except IntegrityError:
                pass
        return
    db.execute(statement)


def _load_rule_states(db, rule_id, dimension_key, subject_keys):
    """Batch-create and load state rows for an evaluation scope."""
    keys = list(dict.fromkeys(subject_keys))
    if not keys:
        return {}
    timestamp = datetime.now()
    _insert_alert_states_ignore_conflicts(db, [{
        'rule_id': rule_id,
        'subject_key': key,
        'dimension_key': dimension_key,
        'state': 'normal',
        'consecutive_matches': 0,
        'updated_at': timestamp,
    } for key in keys])
    rows = db.query(AlertState).filter(
        AlertState.rule_id == rule_id,
        AlertState.dimension_key == dimension_key,
        AlertState.subject_key.in_(keys),
    ).all()
    return {row.subject_key: row for row in rows}


def _cas_update_alert_state(db, state, values):
    """Compare-and-swap on the observed target state only."""
    criteria = [
        AlertState.id == state.id,
        AlertState.state == state.state,
    ]
    result = db.execute(update(AlertState).where(*criteria).values(**values))
    if result.rowcount:
        return True
    db.expire(state)
    db.refresh(state)
    return False


def _record_better_trade_entry(db, state, values):
    """Advance the comparison baseline only after queuing a better-entry notice."""
    stored_values = dict(state.last_value_json or {})
    stored_values['_last_better_entry_values'] = dict(values)
    return _cas_update_alert_state(db, state, {
        'last_value_json': stored_values,
        'updated_at': datetime.now(),
    })


def _observe(
    db, rule, subject_key, dimension_key, matched, values, title, summary,
    consecutive_matches=None, trigger_confirmations=1, recovery_confirmations=1,
    state=None, aggregate=False,
):
    """Apply the normal/triggered/recovered state machine for one observation."""
    timestamp = now_ms()
    if state is None:
        state = _load_rule_states(db, rule.id, dimension_key, [subject_key]).get(subject_key)
    if state is None:
        raise RuntimeError(f'unable to initialize alert state: {rule.id}/{subject_key}/{dimension_key}')

    # A peer evaluator may update this subject between loading the scope and
    # committing it. Rebuild the state transition from the latest row on CAS loss.
    for _attempt in range(3):
        previous = state.state
        previous_values = state.last_value_json or {}
        consecutive_value = (
            consecutive_matches if consecutive_matches is not None
            else (int(state.consecutive_matches or 0) + 1 if matched else 0)
        )
        recovery_count = int(previous_values.get('_recovery_count', 0))

        # Most periodic observations do not advance the state machine. Avoid
        # a CAS write for normal observations and sustained triggered states.
        if (
            not matched
            and previous != 'triggered'
            and consecutive_value == int(state.consecutive_matches or 0)
        ):
            return {'event_status': None, 'sent': 0}
        if matched and previous == 'triggered' and recovery_count == 0:
            return {'event_status': None, 'sent': 0}

        observed_values = dict(values)
        next_state = previous
        next_triggered_at = state.last_triggered_at
        next_recovered_at = state.last_recovered_at
        event_status = None
        if matched:
            observed_values['_recovery_count'] = 0
            observed_values['_last_triggered_values'] = dict(observed_values)
            if previous != 'triggered' and consecutive_value >= trigger_confirmations:
                next_state = 'triggered'
                next_triggered_at = timestamp
                event_status = 'triggered'
                observed_values['_last_better_entry_values'] = dict(observed_values)
        elif previous == 'triggered':
            recovery_count += 1
            observed_values['_recovery_count'] = recovery_count
            last_triggered_values = previous_values.get('_last_triggered_values', previous_values)
            observed_values['_last_triggered_values'] = last_triggered_values
            if recovery_count >= recovery_confirmations:
                next_state = 'normal'
                next_recovered_at = timestamp
                event_status = 'recovered'
                previous_values = last_triggered_values
                title = f'{title}已恢复'
                summary = f'{summary}；当前已恢复至规则阈值内。'
        else:
            observed_values['_recovery_count'] = 0

        if _cas_update_alert_state(db, state, {
            'state': next_state,
            'consecutive_matches': consecutive_value,
            'last_value_json': observed_values,
            'last_triggered_at': next_triggered_at,
            'last_recovered_at': next_recovered_at,
        }):
            values = observed_values
            break
    else:
        raise RuntimeError(f'alert state CAS conflict: {rule.id}/{subject_key}/{dimension_key}')

    if not event_status or (event_status == 'recovered' and not rule.recovery_enabled):
        return {'event_status': event_status, 'sent': 0}
    if event_status == 'triggered' and state.last_notified_at and (
        timestamp - state.last_notified_at < rule.cooldown_seconds * 1000
    ):
        return {'event_status': event_status, 'sent': 0}

    if aggregate:
        return {'event_status': event_status, 'sent': 0, 'state': state, 'previous_values': previous_values}

    event_key = f'rule:{rule.id}|subject:{subject_key}|dimension:{dimension_key}'
    payload = {
        'event_key': event_key,
        'event_type': rule.event_type,
        'status': event_status,
        'occurred_at': timestamp,
        'title': title,
        'summary': summary,
        'data': values,
        '_delivery_context': {'state_ids': [state.id]},
    }
    deliveries = [_delivery(db, rule, channel, event_key, event_status, payload, title, summary) for channel in _rule_channels(db, rule.id)]
    if any(delivery.delivery_status == 'success' for delivery in deliveries):
        _update_notified_states(db, [state.id], timestamp)
    return {
        'event_status': event_status,
        'sent': sum(delivery.delivery_status == 'success' for delivery in deliveries),
    }


def _enabled_rules(db, event_type, rule_id=None):
    query = db.query(AlertRule).filter(
        AlertRule.event_type == event_type,
        AlertRule.enabled.is_(True),
    )
    if rule_id is not None:
        query = query.filter(AlertRule.id == rule_id)
    return query.all()


def _deliver_evaluation_summary(db, rule, checked, events, condition, *, matched_count=None, recovered_count=None):
    """Send one consistently formatted summary per rule evaluation and channel."""
    if not events:
        return 0
    triggered_events = sorted(
        (event for event in events if event['status'] == 'triggered'),
        key=lambda event: event.get('severity', 0),
        reverse=True,
    )
    recovered_events = sorted(
        (event for event in events if event['status'] == 'recovered'),
        key=lambda event: event.get('severity', 0),
        reverse=True,
    )
    updated_events = sorted(
        (event for event in events if event['status'] == 'updated'),
        key=lambda event: event.get('severity', 0),
        reverse=True,
    )
    is_trade_opportunity = rule.event_type == EVENT_TRADE_OPPORTUNITY
    triggered = [
        f'{format_trade_index(index)}\n{event["triggered"]}' if is_trade_opportunity else f'{index}. {event["triggered"]}'
        for index, event in enumerate(triggered_events, start=1)
    ]
    recovered = [event['recovered'] for event in recovered_events]
    updated = [event['updated'] for event in updated_events]
    timestamp = now_ms()
    event_titles = {
        EVENT_FUNDING_RATE: ('资金费率异常', '资金费率已恢复', '资金费率'),
        EVENT_PRICE_VOLUME: ('价格放量异动', '价格放量异动已恢复', '价格放量异动'),
        EVENT_JOB_FAILURE: ('定时任务执行失败', '定时任务已恢复', '定时任务'),
        EVENT_TRADE_OPPORTUNITY: ('可做交易机会', '可做交易机会已退出', '交易机会'),
        EVENT_PRICE_OI_OUTFLOW_RETEST: ('前高反弹结构告警', '前高反弹结构告警已恢复', '前高反弹结构'),
        EVENT_COINGLASS_GLOBAL_ASSET: ('全球资产指标异常', '全球资产指标已恢复', '全球资产指标'),
    }[rule.event_type]
    if triggered and recovered:
        title = f'📊 {event_titles[2]}状态更新'
    elif triggered:
        title = f'🔴 {event_titles[0]}'
    elif updated:
        title = f'🟡 {event_titles[2]}更新'
    else:
        title = f'✅ {event_titles[1]}'

    html_body = None
    if rule.event_type == EVENT_COINGLASS_GLOBAL_ASSET:
        if triggered and recovered:
            title = f'📊 {rule.name} · 状态更新'
        elif triggered:
            title = f'🚨 {rule.name} · 新增异常 {len(triggered)} 个'
        else:
            title = f'✅ {rule.name} · 已恢复 {len(recovered)} 个'
        snapshot_times = {
            event.get('snapshot_time')
            for event in (*triggered_events, *recovered_events)
            if event.get('snapshot_time') is not None
        }
        reference_snapshot_time = max(snapshot_times) if snapshot_times else None
        if len(snapshot_times) == 1:
            snapshot_time_text = format_notification_time(reference_snapshot_time)
        elif snapshot_times:
            snapshot_time_text = '多时间快照'
        else:
            snapshot_time_text = '--'
        delay_warning = (
            ' ⚠'
            if reference_snapshot_time is not None
            and abs(timestamp - reference_snapshot_time) > 5 * 60 * 1000
            else ''
        )
        time_section = (
            f'数据时间：{snapshot_time_text}\n'
            f'推送时间：{format_notification_time(timestamp)}{delay_warning}'
        )
        sections = []
        html_sections = []
        if triggered:
            symbols = '、'.join(event['symbol'] for event in triggered_events)
            sections.append(f'异常币种：{symbols}')
            html_symbols = '、'.join(
                _format_coinglass_telegram_symbol(event['symbol'])
                for event in triggered_events
            )
            html_sections.append(f'异常币种：{html_symbols}')
            sections.append('\n'.join(triggered))
        for index, event in enumerate(triggered_events, start=1):
            symbol, separator, details = event['triggered'].partition('\n')
            details = _format_coinglass_telegram_details(details)
            html_symbol = _format_coinglass_telegram_symbol(symbol, bold=True)
            if len(triggered_events) == 1:
                html_sections.append(
                    f'{html_symbol}{separator}{details}'
                )
            else:
                html_sections.append(
                    f'{index}. {html_symbol}{separator}{details}'
                )
        if recovered:
            sections.append(f'本轮恢复 · {len(recovered)} 个\n' + '\n'.join(recovered))
            html_recoveries = []
            for event in recovered_events:
                symbol = event['symbol']
                html_recoveries.append(
                    f'{_format_coinglass_telegram_symbol(symbol, bold=True)}'
                    f'{escape(event["recovered"][len(symbol):])}'
                )
            html_sections.append(f'本轮恢复 · {len(recovered)} 个\n' + '\n'.join(html_recoveries))
        sections.append(condition)
        sections.append(
            f'本轮：检查 {checked} · 当前异常 {matched_count if matched_count is not None else len(triggered)}'
            f' · 新触发 {len(triggered)} · 恢复 {recovered_count if recovered_count is not None else len(recovered)}'
        )
        html_sections.extend([escape(condition), escape(sections[-1])])
        sections.append(time_section)
        html_sections.append(escape(time_section))
        html_body = '\n\n'.join(html_sections)
    elif is_trade_opportunity:
        if triggered and not recovered:
            title = f'📣 {event_titles[0]} · {len(triggered)} 个'
        elif recovered and not triggered:
            title = f'❌ {event_titles[1]} · {len(recovered)} 个'
        elif updated and not triggered and not recovered:
            title = f'🔄 {event_titles[2]}更新'
        sections = []
        if triggered:
            sections.append('\n\n'.join(triggered))
        if updated:
            sections.append('\n\n'.join(
                f'{format_trade_index(index)}\n{event["updated"]}'
                for index, event in enumerate(updated_events, start=1)
            ))
        if recovered:
            sections.append('\n\n'.join(
                f'{format_trade_index(index)}\n{event["recovered"]}'
                for index, event in enumerate(recovered_events, start=1)
            ))
        sections.append(condition)
        sections.append(
            f'扫描 {checked} · 当前机会 {len(triggered)} · '
            f'更优更新 {len(updated)} · 已恢复 {len(recovered)}',
        )
        sections.append(f'推送 {format_notification_time(timestamp)}')
    else:
        sections = [condition]
        if triggered:
            sections.append(f'🔴 当前异常 · {len(triggered)} 个\n' + '\n'.join(triggered))
        if recovered:
            sections.append(f'✅ 已恢复 · {len(recovered)} 个\n' + '\n'.join(recovered))
        sections.append(f'本轮：检查 {checked} · 异常 {len(triggered)} · 恢复 {len(recovered)}')
        sections.append(f'时间：{format_notification_time(timestamp)}')

    payload = {
        'event_type': rule.event_type,
        'status': 'summary',
        'occurred_at': timestamp,
        'checked': checked,
        'triggered': len(triggered),
        'recovered': len(recovered),
    }
    if rule.event_type == EVENT_COINGLASS_GLOBAL_ASSET:
        payload['matched'] = matched_count
        payload['recovered_count'] = recovered_count
    state_ids = [event['state'].id for event in events if event.get('state') is not None]
    payload['_delivery_context'] = {'state_ids': state_ids}
    deliveries = [
        _delivery(
            db, rule, channel, f'rule:{rule.id}|evaluation:{timestamp}', 'summary', payload,
            title, '\n\n'.join(sections), include_time=False, html_body=html_body,
        )
        for channel in _rule_channels(db, rule.id)
    ]
    if any(delivery.delivery_status == 'success' for delivery in deliveries):
        _update_notified_states(db, state_ids, timestamp)
    return sum(delivery.delivery_status == 'success' for delivery in deliveries)


def _evaluation_metrics(started_at, stages, **extra):
    total_ms = round((time.perf_counter() - started_at) * 1000, 2)
    return {
        'duration_ms': total_ms,
        'stage_ms': {name: round(value, 2) for name, value in stages.items()},
        **extra,
    }


def _persist_evaluation_run_result(bind, run_id, result, error_message=None):
    """Finalize a run in a short transaction independent of the evaluator session."""
    status = result.get('status', 'error')
    values = {
        'status': status,
        'checked_count': result.get('checked', 0),
        'matched_count': result.get('matched', 0),
        'sent_count': result.get('sent', 0),
        'error_message': error_message if error_message is not None else result.get('error'),
        'completed_at': now_ms(),
    }
    metrics = result.get('metrics') or {}
    last_error = None
    for attempt in range(2):
        try:
            with bind.begin() as connection:
                updated = connection.execute(
                    AlertEvaluationRun.__table__.update()
                    .where(AlertEvaluationRun.id == run_id)
                    .where(AlertEvaluationRun.status == 'running')
                    .values(**values)
                )
                if updated.rowcount == 0:
                    return True
                if metrics:
                    connection.execute(
                        AlertEvaluationMetric.__table__.insert().values(
                            run_id=run_id,
                            metrics_json=metrics,
                        )
                    )
            return True
        except Exception as exc:
            last_error = exc
            logger.warning(
                '告警评估运行记录收口失败: run_id=%s attempt=%s error=%s',
                run_id, attempt + 1, exc,
            )
    logger.exception('告警评估运行记录收口失败且重试耗尽: run_id=%s', run_id, exc_info=last_error)
    return False


PRICE_VOLUME_LOOKBACK_MS = 26 * 60 * 60 * 1000
EVALUATION_QUERY_TIMEOUT_MS = 4 * 60 * 1000


def _load_price_volume_metrics(db, scope_limit):
    """Calculate the per-symbol price and volume metrics in the database.

    The 26-hour range bounds each 5-minute series to roughly 312 rows before
    the window function keeps the latest 289 observations.
    """
    dialect = getattr(getattr(db, 'get_bind', lambda: None)(), 'dialect', None)
    if is_clickhouse_read() and getattr(dialect, 'name', '') != 'sqlite':
        return get_clickhouse_repository().price_volume_metrics(scope_limit=scope_limit)

    query_hint = (
        f'/*+ MAX_EXECUTION_TIME({EVALUATION_QUERY_TIMEOUT_MS}) */ '
        if db.get_bind().dialect.name == 'mysql' else ''
    )
    rows = db.execute(text(f"""
        WITH latest_snapshot AS (
          SELECT MAX(close_time) AS snapshot_time FROM market_tickers
        ), top_symbols AS (
          SELECT mt.symbol, latest_snapshot.snapshot_time
          FROM market_tickers AS mt
          JOIN latest_snapshot ON mt.close_time = latest_snapshot.snapshot_time
          ORDER BY mt.quote_volume DESC
          LIMIT :scope_limit
        ), ranked_klines AS (
          SELECT
            k.symbol, k.open_time, k.open_price, k.close_price, k.quote_volume,
            ROW_NUMBER() OVER (
              PARTITION BY k.symbol ORDER BY k.open_time DESC
            ) AS rn
          FROM market_klines AS k
          JOIN top_symbols AS s ON s.symbol = k.symbol
          WHERE k.exchange = 'binance'
            AND k.period = '5m'
            AND k.open_time >= s.snapshot_time - :lookback_ms
            AND k.open_time <= s.snapshot_time
        ), metrics AS (
          SELECT
            symbol,
            MAX(CASE WHEN rn = 1 THEN open_time END) AS open_time,
            MAX(CASE WHEN rn = 1 THEN close_price END) AS close_price,
            1.0 * (MAX(CASE WHEN rn = 1 THEN close_price END)
              - MAX(CASE WHEN rn = 1 THEN open_price END))
              / NULLIF(MAX(CASE WHEN rn = 1 THEN open_price END), 0) AS price_change,
            MAX(CASE WHEN rn = 1 THEN quote_volume END)
              / NULLIF(AVG(CASE WHEN rn BETWEEN 2 AND 289 THEN quote_volume END), 0)
              AS volume_ratio,
            COUNT(*) AS kline_count,
            SUM(CASE WHEN rn BETWEEN 2 AND 289 AND quote_volume IS NOT NULL
              THEN 1 ELSE 0 END) AS historical_volume_count
          FROM ranked_klines
          WHERE rn <= 289
          GROUP BY symbol
        )
        SELECT {query_hint}
          s.symbol,
          m.open_time,
          m.close_price,
          m.price_change,
          m.volume_ratio,
          COALESCE(m.kline_count, 0) AS kline_count,
          COALESCE(m.historical_volume_count, 0) AS historical_volume_count
        FROM top_symbols AS s
        LEFT JOIN metrics AS m ON m.symbol = s.symbol
        ORDER BY s.symbol
    """), {
        'scope_limit': int(scope_limit),
        'lookback_ms': PRICE_VOLUME_LOOKBACK_MS,
    }).mappings().all()
    return {
        row['symbol']: {
            'open_time': row['open_time'],
            'close_price': float(row['close_price']) if row['close_price'] is not None else None,
            'price_change': float(row['price_change']) if row['price_change'] is not None else None,
            'volume_ratio': float(row['volume_ratio']) if row['volume_ratio'] is not None else None,
            'kline_count': int(row['kline_count'] or 0),
            'historical_volume_count': int(row['historical_volume_count'] or 0),
        }
        for row in rows
    }


def _format_coinglass_metric(metric, value):
    if value is None:
        return '--'
    if metric == 'oi_market_cap_ratio':
        return f'{float(value):.8f}'
    if metric == 'avg_funding_rate':
        return f'{float(value):+.4f}%'
    if metric in {'h1_oi_change', 'h4_oi_change', 'h24_oi_change', 'h24_price_change', 'h24_volume_change'}:
        return f'{float(value):+.2f}%'
    return f'{float(value):,.4f}'


def _format_coinglass_asset_value(metric, value):
    if value is None:
        return '--'
    if metric == 'oi_market_cap_ratio':
        formatted = f'{float(value):.8f}'.rstrip('0')
        whole, _, fraction = formatted.partition('.')
        return f'{whole}.{fraction.ljust(2, "0")}'
    if metric in COINGLASS_PERCENT_METRICS:
        precision = 4 if metric == 'avg_funding_rate' else 2
        return f'{float(value):+.{precision}f}%'
    if metric == 'price':
        return f'${format_trade_price(value)}'
    if metric in COINGLASS_AMOUNT_METRICS:
        amount = float(value)
        for size, suffix in ((1e12, 'T'), (1e9, 'B'), (1e6, 'M'), (1e3, 'K')):
            if abs(amount) >= size:
                return f'${amount / size:,.2f}{suffix}'
        return f'${amount:,.2f}'
    return _format_coinglass_metric(metric, value)


def _format_coinglass_long_short_ratios(row):
    labels = ('账户多空比', '大户账户多空比', '大户持仓多空比')
    return '\n'.join(
        f'{label}：{"--" if row.get(field) is None else f"{float(row[field]):.3f}"}'
        for label, field in zip(labels, COINGLASS_LONG_SHORT_FIELDS)
    )


def _coinglass_binance_symbol(symbol):
    normalized = str(symbol or '').strip().upper()
    return normalized if normalized.endswith('USDT') else f'{normalized}USDT'


def _coinglass_binance_market_url(symbol):
    return (
        f'{config.BINANCE_APP_MARKET_URL_PREFIX}'
        f'{quote(_coinglass_binance_symbol(symbol), safe="")}'
    )


def _format_coinglass_telegram_symbol(symbol, *, bold=False):
    display_symbol = escape(str(symbol or ''))
    if bold:
        display_symbol = f'<b>{display_symbol}</b>'
    return (
        f'<a href="{escape(_coinglass_binance_market_url(symbol), quote=True)}">'
        f'{display_symbol}</a>'
    )


def _format_coinglass_asset(symbol, row, conditions):
    fields = [
        'oi_market_cap_ratio', 'h4_oi_change', 'h24_oi_change', 'price',
        'h24_price_change', 'open_interest', 'market_cap', 'avg_funding_rate',
    ]
    fields.extend(
        metric for metric in dict.fromkeys(item['metric'] for item in conditions)
        if metric not in fields
    )
    labels = [COINGLASS_METRIC_LABELS[metric] for metric in fields]
    widths = [sum(2 if unicodedata.east_asian_width(char) in 'WF' else 1 for char in label) for label in labels]
    max_width = max(widths)
    return '\n'.join([symbol] + [
        f'{label}{" " * (max_width - width)}： {_format_coinglass_asset_value(metric, row.get(metric))}'
        for metric, label, width in zip(fields, labels, widths)
    ] + [_format_coinglass_long_short_ratios(row)])


def _format_coinglass_condition_label(condition):
    label = COINGLASS_METRIC_LABELS[condition.get('metric', 'h24_liquidation')]
    return f'|{label}|' if condition.get('direction', 'absolute') == 'absolute' else label


def _format_coinglass_condition_threshold(condition):
    metric = condition.get('metric', 'h24_liquidation')
    direction = condition.get('direction', 'absolute')
    threshold = _format_coinglass_asset_value(metric, abs(float(condition['threshold'])))
    if direction == 'absolute':
        threshold = threshold.lstrip('+')
    if direction == 'negative':
        return f'≤ -{threshold.lstrip("+")}'
    return f'≥ {threshold}'


def _format_coinglass_recovery_value(metric, value, direction):
    formatted = _format_coinglass_asset_value(metric, value)
    return formatted.lstrip('+') if direction == 'absolute' else formatted


def _format_coinglass_snapshot(row):
    fields = ('oi_market_cap_ratio', 'price', 'h24_price_change', 'open_interest', 'market_cap')
    snapshot = ' · '.join(
        f'{COINGLASS_METRIC_LABELS[field]} {_format_coinglass_asset_value(field, row.get(field))}'
        for field in fields
    )
    funding_rate = _format_coinglass_asset_value('avg_funding_rate', row.get('avg_funding_rate'))
    return (
        f'当前快照：{snapshot} · 资金费率 {funding_rate}'
        f' · {_format_coinglass_long_short_ratios(row)}'
    )


def _format_coinglass_recovery(symbol, row, observations, previous_values):
    current_items = observations or []
    previous_items = previous_values.get('conditions') or (
        [previous_values] if 'metric' in previous_values else []
    )
    recovery_items = []
    for index, current in enumerate(current_items):
        previous = previous_items[index] if index < len(previous_items) else {}
        if not current.get('matched') and previous.get('matched', True):
            recovery_items.append((current, previous))
    if not recovery_items:
        recovery_items = [
            (current, previous_items[index] if index < len(previous_items) else {})
            for index, current in enumerate(current_items)
            if not current.get('matched')
        ]

    current_text = []
    criterion_text = []
    previous_text = []
    for current, previous in recovery_items:
        metric = current.get('metric', 'h24_liquidation')
        direction = current.get('direction', 'absolute')
        label = _format_coinglass_condition_label(current)
        current_value = _format_coinglass_recovery_value(metric, current.get('value'), direction)
        previous_value = _format_coinglass_recovery_value(metric, previous.get('value'), direction)
        current_text.append(f'{label}当前 {current_value}')
        criterion_text.append(f'{label}已不再满足 {_format_coinglass_condition_threshold(current)}')
        previous_text.append(f'{label} {previous_value}')

    return '\n'.join((
        symbol,
        '恢复项：' + '；'.join(current_text),
        '恢复判据：' + '；'.join(criterion_text),
        '触发值：' + '；'.join(previous_text),
        _format_coinglass_snapshot(row),
    ))


def _format_coinglass_telegram_details(details):
    # Telegram's code font renders narrow spaces as a full cell, so place the
    # fractional spacer outside the code entity while keeping the text fixed-width.
    lines = []
    for line in details.split('\n'):
        label, separator, value = line.partition('：')
        if separator and label.rstrip(' ') in {'价格', '价格（24h）', '持仓', '市值'} and label.endswith(' '):
            lines.append(f'<code>{escape(label[:-1])}</code>\u2009<code>：{escape(value)}</code>')
        else:
            lines.append(f'<code>{escape(line)}</code>')
    return '\n'.join(lines)


def _format_coinglass_conditions(conditions, match_mode):
    formatted = []
    for item in conditions:
        metric = item.get('metric', 'h24_liquidation')
        direction = item.get('direction', 'absolute')
        label = _format_coinglass_condition_label(item)
        threshold = Decimal(str(item['threshold']))
        if direction == 'negative':
            threshold = -threshold
        threshold_text = format(threshold, 'f')
        if '.' in threshold_text:
            threshold_text = threshold_text.rstrip('0').rstrip('.')
        suffix = '%' if metric in COINGLASS_PERCENT_METRICS else ''
        operator = '≤' if direction == 'negative' else '≥'
        formatted.append(f'{label} {operator} {threshold_text}{suffix}')
    return '筛选条件：' + (' 且 ' if match_mode == 'all' else ' 或 ').join(formatted)


def evaluate_coinglass_global_asset_rules(session=None, rule_id=None):
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    own_session = session is None
    db = session or get_session()
    started_at = time.perf_counter()
    stages = defaultdict(float)
    try:
        rules = _enabled_rules(db, EVENT_COINGLASS_GLOBAL_ASSET, rule_id=rule_id)
        if not rules:
            return {
                'status': 'success', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
                'metrics': _evaluation_metrics(started_at, stages, symbols=0),
            }
        stage_started = time.perf_counter()
        assets = load_latest_global_assets(session=db)
        stages['asset_load_ms'] += (time.perf_counter() - stage_started) * 1000
        sent = checked = matched_count = 0
        for rule in rules:
            params = rule.params_json or {}
            conditions = params.get('conditions') or [params]
            match_mode = params.get('match_mode', 'all')
            recovery_confirmations = int(params.get('recovery_confirmations', 3))
            scope_symbols = set((rule.scope_json or {}).get('symbols') or [])
            scoped_assets = {
                symbol: row for symbol, row in assets.items()
                if not scope_symbols or symbol.upper() in scope_symbols
            }
            dimension = (
                f"{conditions[0].get('metric', 'h24_liquidation')}:{conditions[0].get('direction', 'absolute')}"
                if len(conditions) == 1 else 'composite'
            )
            states = _load_rule_states(db, rule.id, dimension, scoped_assets)
            events = []
            rule_checked = rule_matched = rule_recovered = 0
            for symbol, row in scoped_assets.items():
                observations = []
                for condition in conditions:
                    metric = condition.get('metric', 'h24_liquidation')
                    value = row.get(metric)
                    if value is None:
                        break
                    value = float(value)
                    threshold = float(condition['threshold'])
                    direction = condition.get('direction', 'absolute')
                    condition_matched = (
                        abs(value) >= threshold if direction == 'absolute'
                        else value >= threshold if direction == 'positive'
                        else value <= -threshold
                    )
                    observations.append({
                        'metric': metric, 'value': value, 'threshold': threshold,
                        'direction': direction, 'matched': condition_matched,
                    })
                if len(observations) != len(conditions):
                    continue
                matched = (all if match_mode == 'all' else any)(
                    item['matched'] for item in observations
                )
                values = {'conditions': observations, 'match_mode': match_mode, 'snapshot_time': row.get('snapshot_time')}
                if len(observations) == 1:
                    values.update(observations[0])
                observed_text = ' · '.join(
                    f"{item['metric']} {_format_coinglass_metric(item['metric'], item['value'])}"
                    for item in observations
                )
                checked += 1
                rule_checked += 1
                matched_count += int(matched)
                rule_matched += int(matched)
                result = _observe(
                    db,
                    rule,
                    symbol,
                    dimension,
                    matched,
                    values,
                    f'{symbol} 全球资产指标异常',
                    observed_text,
                    recovery_confirmations=recovery_confirmations,
                    state=states.get(symbol),
                    aggregate=True,
                )
                rule_recovered += int(result.get('event_status') == 'recovered')
                if result.get('state') and result['event_status']:
                    previous = result.get('previous_values') or {}
                    events.append({
                        'status': result['event_status'],
                        'state': result['state'],
                        'symbol': symbol,
                        'snapshot_time': row.get('snapshot_time'),
                        'severity': max(abs(item['value']) / item['threshold'] for item in observations),
                        'triggered': _format_coinglass_asset(symbol, row, conditions),
                        'recovered': _format_coinglass_recovery(
                            symbol, row, observations, previous,
                        ),
                    })
            sent += _deliver_evaluation_summary(
                db,
                rule,
                rule_checked,
                events,
                _format_coinglass_conditions(conditions, match_mode),
                matched_count=rule_matched,
                recovered_count=rule_recovered,
            )
        db.commit()
        return {
            'status': 'success', 'evaluated': len(rules), 'checked': checked,
            'matched': matched_count, 'sent': sent,
            'metrics': _evaluation_metrics(started_at, stages, symbols=len(assets)),
        }
    except Exception:
        db.rollback()
        logger.exception('CoinGlass 全球资产告警评估失败')
        return {
            'status': 'error', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'CoinGlass global asset evaluation failed',
            'metrics': _evaluation_metrics(started_at, stages),
        }
    finally:
        if own_session:
            db.close()


def evaluate_funding_rate_rules(session=None, rule_id=None):
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    own_session = session is None
    db = session or get_session()
    started_at = time.perf_counter()
    stages = defaultdict(float)
    try:
        rules = _enabled_rules(db, EVENT_FUNDING_RATE, rule_id=rule_id)
        if not rules:
            return {
                'status': 'success', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
                'metrics': _evaluation_metrics(started_at, stages, symbols=0),
            }
        stage_started = time.perf_counter()
        dialect = getattr(getattr(db, 'get_bind', lambda: None)(), 'dialect', None)
        market_session = db if getattr(dialect, 'name', '') == 'sqlite' or not is_clickhouse_read() else None
        rates = load_latest_funding_rates(session=market_session)
        stages['rate_load_ms'] += (time.perf_counter() - stage_started) * 1000
        sent = checked = matched_count = 0
        for rule in rules:
            params = rule.params_json or {}
            threshold = float(params.get('threshold'))
            direction = params.get('direction', 'absolute')
            recovery_confirmations = int(params.get('recovery_confirmations', 3))
            stage_started = time.perf_counter()
            states = _load_rule_states(db, rule.id, direction, rates)
            stages['state_load_ms'] += (time.perf_counter() - stage_started) * 1000
            events = []
            rule_checked = 0
            stage_started = time.perf_counter()
            for symbol, row in rates.items():
                if row['funding_rate'] is None:
                    continue
                rate = row['funding_rate']
                matched = abs(rate) >= threshold if direction == 'absolute' else (rate >= threshold if direction == 'positive' else rate <= -threshold)
                checked += 1
                rule_checked += 1
                matched_count += int(matched)
                result = _observe(
                    db, rule, symbol, direction, matched,
                    {'funding_rate': rate, 'threshold': threshold, 'direction': direction, 'event_time': row['event_time']},
                    f'{symbol} 资金费率异常',
                    f'资金费率 {rate * 100:.4f}%，规则阈值 {threshold * 100:.4f}%。',
                    recovery_confirmations=recovery_confirmations,
                    state=states.get(symbol),
                    aggregate=True,
                )
                if result.get('state') and result['event_status']:
                    previous_rate = float((result['previous_values'] or {}).get('funding_rate') or 0)
                    events.append({
                        'status': result['event_status'],
                        'state': result['state'],
                        'severity': abs(rate) / threshold,
                        'triggered': (
                            f'{symbol}  {format_signed_percent(rate, 4)}'
                            f'  · {abs(rate) / threshold:.2f}x 阈值'
                        ),
                        'recovered': (
                            f'{symbol}  当前 {format_signed_percent(rate, 4)}'
                            f'  · 之前 {format_signed_percent(previous_rate, 4)}'
                        ),
                    })
            stages['observation_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            sent += _deliver_evaluation_summary(
                db, rule, rule_checked, events, f'规则：绝对值 ≥ {threshold * 100:.4f}%',
            )
            stages['delivery_ms'] += (time.perf_counter() - stage_started) * 1000
        stage_started = time.perf_counter()
        db.commit()
        stages['commit_ms'] += (time.perf_counter() - stage_started) * 1000
        return {
            'status': 'success', 'evaluated': len(rules), 'checked': checked,
            'matched': matched_count, 'sent': sent,
            'metrics': _evaluation_metrics(started_at, stages, symbols=len(rates)),
        }
    except Exception:
        db.rollback()
        logger.exception('资金费率告警评估失败')
        return {
            'status': 'error', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'funding rate evaluation failed',
            'metrics': _evaluation_metrics(started_at, stages),
        }
    finally:
        if own_session:
            db.close()


def evaluate_price_volume_rules(session=None, rule_id=None):
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    own_session = session is None
    db = session or get_session()
    started_at = time.perf_counter()
    stages = defaultdict(float)
    try:
        rules = _enabled_rules(db, EVENT_PRICE_VOLUME, rule_id=rule_id)
        sent = checked = matched_count = 0
        for rule in rules:
            params = rule.params_json or {}
            scope = rule.scope_json or {}
            events = []
            rule_checked = 0
            stage_started = time.perf_counter()
            metrics_by_symbol = _load_price_volume_metrics(
                db, int(scope.get('limit', PRICE_VOLUME_DEFAULT_SCOPE_LIMIT)),
            )
            stages['metric_load_ms'] += (time.perf_counter() - stage_started) * 1000
            symbols = list(metrics_by_symbol)
            direction = params.get('direction', 'absolute')
            stage_started = time.perf_counter()
            states = _load_rule_states(db, rule.id, direction, symbols)
            stages['state_load_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            for symbol in symbols:
                metric = metrics_by_symbol[symbol]
                price_change = metric['price_change']
                volume_ratio = metric['volume_ratio']
                close_price = metric['close_price']
                if (
                    metric['kline_count'] < 2
                    or metric['historical_volume_count'] == 0
                    or price_change is None
                    or volume_ratio is None
                ):
                    continue
                price_threshold = float(params['price_change_threshold'])
                volume_threshold = float(params['volume_ratio_threshold'])
                direction_match = abs(price_change) >= price_threshold if direction == 'absolute' else (price_change >= price_threshold if direction == 'up' else price_change <= -price_threshold)
                is_match = direction_match and volume_ratio >= volume_threshold
                checked += 1
                rule_checked += 1
                matched_count += int(is_match)
                result = _observe(
                    db, rule, symbol, direction, is_match,
                    {'price_change': price_change, 'price_change_threshold': price_threshold, 'volume_ratio': volume_ratio, 'volume_ratio_threshold': volume_threshold, 'close_price': close_price, 'open_time': metric['open_time']},
                    f'{symbol} 价格放量异动',
                    f'5分钟涨跌 {price_change * 100:.2f}%，成交额放大 {volume_ratio:.2f} 倍。',
                    state=states.get(symbol),
                    aggregate=True,
                )
                if result.get('state') and result['event_status']:
                    previous = result['previous_values'] or {}
                    previous_change = float(previous.get('price_change') or 0)
                    previous_ratio = float(previous.get('volume_ratio') or 0)
                    previous_price = previous.get('close_price')
                    events.append({
                        'status': result['event_status'],
                        'state': result['state'],
                        'severity': max(
                            abs(price_change) / price_threshold,
                            volume_ratio / volume_threshold,
                        ),
                        'triggered': (
                            f'{symbol}  {format_signed_percent(price_change)}'
                            f'  · {volume_ratio:.2f}x · {format_price(close_price)}'
                        ),
                        'recovered': (
                            f'{symbol}  当前 {format_signed_percent(price_change)}'
                            f' · {volume_ratio:.2f}x · {format_price(close_price)}'
                            f'  · 之前 {format_signed_percent(previous_change)}'
                            f' · {previous_ratio:.2f}x · {format_price(previous_price)}'
                        ),
                    })
            stages['observation_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            sent += _deliver_evaluation_summary(
                db, rule, rule_checked, events,
                f'规则：涨跌幅 ≥ {format_signed_percent(price_threshold)} · 放量 ≥ {volume_threshold:.2f}x',
            )
            stages['delivery_ms'] += (time.perf_counter() - stage_started) * 1000
        stage_started = time.perf_counter()
        db.commit()
        stages['commit_ms'] += (time.perf_counter() - stage_started) * 1000
        return {
            'status': 'success', 'evaluated': len(rules), 'checked': checked,
            'matched': matched_count, 'sent': sent,
            'metrics': _evaluation_metrics(
                started_at, stages, symbols=len(symbols) if rules else 0,
                kline_rows=sum(metric['kline_count'] for metric in metrics_by_symbol.values()) if rules else 0,
            ),
        }
    except Exception:
        db.rollback()
        logger.exception('价格放量告警评估失败')
        return {
            'status': 'error', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'price volume evaluation failed',
            'metrics': _evaluation_metrics(started_at, stages),
        }
    finally:
        if own_session:
            db.close()


def evaluate_trade_opportunity_rules(session=None, rule_id=None):
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    own_session = session is None
    db = session or get_session()
    started_at = time.perf_counter()
    stages = defaultdict(float)
    try:
        rules = _enabled_rules(db, EVENT_TRADE_OPPORTUNITY, rule_id=rule_id)
        if not rules:
            return {
                'status': 'success', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
                'metrics': _evaluation_metrics(started_at, stages, symbols=0),
            }

        stage_started = time.perf_counter()
        snapshot = get_trade_opportunity_snapshot()
        rows = snapshot.get('data') or []
        snapshot_time = snapshot.get('cache_update_time')
        stages['snapshot_load_ms'] += (time.perf_counter() - stage_started) * 1000
        symbols = [row.get('symbol') for row in rows if row.get('symbol')]
        sent = checked = matched_count = 0
        stop_loss_ranges = {}

        for rule in rules:
            params = rule.params_json or {}
            minimum = float(params['min_stop_loss_percent'])
            maximum = float(params['max_stop_loss_percent'])
            trigger_confirmations = int(
                params.get('trigger_confirmations', TRADE_OPPORTUNITY_TRIGGER_CONFIRMATIONS),
            )
            recovery_confirmations = int(
                params.get('recovery_confirmations', TRADE_OPPORTUNITY_RECOVERY_CONFIRMATIONS),
            )
            better_entry_threshold = float(
                params.get('better_entry_threshold', TRADE_OPPORTUNITY_BETTER_ENTRY_THRESHOLD),
            )
            better_entry_unit = params.get('better_entry_unit', 'r')
            stop_loss_ranges[str(rule.id)] = {'min': minimum, 'max': maximum}
            stage_started = time.perf_counter()
            states = _load_rule_states(db, rule.id, 'actionable', symbols)
            stages['state_load_ms'] += (time.perf_counter() - stage_started) * 1000
            events = []
            rule_checked = 0
            stage_started = time.perf_counter()
            for row in rows:
                symbol = row.get('symbol')
                if not symbol:
                    continue
                plan = row.get('trade_plan') or {}
                raw_stop_percent = plan.get('stop_loss_percent')
                try:
                    raw_stop_percent = float(raw_stop_percent)
                    stop_percent = abs(raw_stop_percent)
                except (TypeError, ValueError):
                    raw_stop_percent = None
                    stop_percent = None
                actionable = (
                    row.get('entry_state') in {'可做多', '可做空'}
                    and plan.get('status') == 'ready'
                    and plan.get('space_status') == 'adequate'
                    and stop_percent is not None
                    and minimum <= stop_percent <= maximum
                )
                values = {
                    'entry_state': row.get('entry_state'),
                    'trend_state': row.get('trend_state'),
                    'current_price': row.get('current_price'),
                    'entry_score': row.get('entry_score'),
                    'trend_score': row.get('trend_score'),
                    'timing_score': row.get('timing_score'),
                    'risk_score': row.get('risk_score'),
                    'risk_reasons': row.get('risk_reasons') or [],
                    'snapshot_time': snapshot_time,
                    'min_stop_loss_percent': minimum,
                    'max_stop_loss_percent': maximum,
                    'stop_loss_percent': raw_stop_percent,
                    'trade_plan': plan,
                }
                checked += 1
                rule_checked += 1
                matched_count += int(actionable)
                state = states.get(symbol)
                result = _observe(
                    db, rule, symbol, 'actionable', actionable, values,
                    f'{symbol} 可做交易机会',
                    f'当前不满足严格可做或止损范围 {minimum:g}%..{maximum:g}%。',
                    trigger_confirmations=trigger_confirmations,
                    recovery_confirmations=recovery_confirmations,
                    state=state, aggregate=True,
                )
                better_entry = None
                if actionable and state and state.state == 'triggered':
                    better_entry = trade_entry_improvement(
                        state.last_value_json or {}, row.get('entry_state'), plan,
                        better_entry_threshold, better_entry_unit,
                    )
                    if better_entry and not _record_better_trade_entry(db, state, values):
                        better_entry = None
                if result.get('state') and result['event_status']:
                    previous = result['previous_values'] or {}
                    if result['event_status'] == 'triggered':
                        trigger = format_trade_opportunity_trigger(symbol, row, plan)
                    else:
                        trigger = None
                    previous_plan = previous.get('trade_plan') or {}
                    events.append({
                        'status': result['event_status'],
                        'state': result['state'],
                        'severity': abs(float(row.get('entry_score') or 0)),
                        'direction': row.get('entry_state'),
                        'triggered': trigger or f'{symbol}  {row.get("entry_state") or "-"}',
                        'recovered': format_trade_opportunity_recovery(
                            symbol, row.get('entry_state'), previous, previous_plan,
                        ),
                    })
                if better_entry:
                    events.append({
                        'status': 'updated',
                        'severity': better_entry['improvement'],
                        'updated': format_trade_opportunity_update(
                            symbol, row, plan, better_entry,
                        ),
                    })
            stages['observation_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            sent += _deliver_evaluation_summary(
                db, rule, rule_checked, events,
                f'规则：严格可做 · 止损范围 {minimum:g}%–{maximum:g}%\n'
                f'连续确认 {trigger_confirmations} 次触发 · 连续失配 {recovery_confirmations} 次退出\n'
                f'更优入场阈值 {better_entry_threshold:g}{better_entry_unit.upper()}\n'
                f'数据 {format_notification_time(snapshot_time)}',
            )
            stages['delivery_ms'] += (time.perf_counter() - stage_started) * 1000
        stage_started = time.perf_counter()
        db.commit()
        stages['commit_ms'] += (time.perf_counter() - stage_started) * 1000
        return {
            'status': 'success', 'evaluated': len(rules), 'checked': checked,
            'matched': matched_count, 'sent': sent,
            'metrics': _evaluation_metrics(
                started_at,
                stages,
                symbols=len(symbols),
                snapshot_time=snapshot_time,
                stop_loss_ranges=stop_loss_ranges,
            ),
        }
    except Exception:
        db.rollback()
        logger.exception('交易机会告警评估失败')
        return {
            'status': 'error', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'trade opportunity evaluation failed',
            'metrics': _evaluation_metrics(started_at, stages),
        }
    finally:
        if own_session:
            db.close()


def evaluate_price_oi_outflow_retest_rules(session=None, rule_id=None):
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    own_session = session is None
    db = session or get_session()
    started_at = time.perf_counter()
    stages = defaultdict(float)
    try:
        rules = _enabled_rules(db, EVENT_PRICE_OI_OUTFLOW_RETEST, rule_id=rule_id)
        if not rules:
            return {
                'status': 'success', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
                'metrics': _evaluation_metrics(started_at, stages, symbols=0),
            }

        stage_started = time.perf_counter()
        snapshot = get_trade_opportunity_snapshot()
        rows = snapshot.get('data') or []
        snapshot_time = snapshot.get('cache_update_time')
        stages['snapshot_load_ms'] += (time.perf_counter() - stage_started) * 1000
        symbols = [row.get('symbol') for row in rows if row.get('symbol')]
        sent = checked = matched_count = 0
        rule_configs = {}

        for rule in rules:
            raw_params = rule.params_json or {}
            params = {
                'high_timeframe': raw_params.get('high_timeframe', '1h'),
                'retest_tolerance_percent': float(raw_params.get('retest_tolerance_percent', STRUCTURE_RETEST_TOLERANCE_PERCENT)),
                'min_oi_increase_percent': float(raw_params.get('min_oi_increase_percent', STRUCTURE_RETEST_MIN_OI_INCREASE_PERCENT)),
                'min_outflow_ratio_percent': float(raw_params.get('min_outflow_ratio_percent', STRUCTURE_RETEST_MIN_OUTFLOW_RATIO_PERCENT)),
                'min_outflow_increase_percent': float(raw_params.get('min_outflow_increase_percent', STRUCTURE_RETEST_MIN_OUTFLOW_INCREASE_PERCENT)),
            }
            high_timeframe = params['high_timeframe']
            trigger_confirmations = int(
                raw_params.get('trigger_confirmations', STRUCTURE_RETEST_TRIGGER_CONFIRMATIONS),
            )
            recovery_confirmations = int(
                raw_params.get('recovery_confirmations', STRUCTURE_RETEST_RECOVERY_CONFIRMATIONS),
            )
            rule_configs[str(rule.id)] = dict(params)
            states = _load_rule_states(db, rule.id, high_timeframe, symbols)
            events = []
            rule_checked = 0
            stage_started = time.perf_counter()
            for row in rows:
                symbol = row.get('symbol')
                if not symbol:
                    continue
                metric = _aggregate_structure_metric(row)
                observation = _structure_retest_observation(metric, params)
                if observation is None:
                    continue
                values = {
                    **observation,
                    'snapshot_time': snapshot_time,
                    'retest_tolerance_percent': params['retest_tolerance_percent'],
                    'min_oi_increase_percent': params['min_oi_increase_percent'],
                    'min_outflow_ratio_percent': params['min_outflow_ratio_percent'],
                    'min_outflow_increase_percent': params['min_outflow_increase_percent'],
                }
                checked += 1
                rule_checked += 1
                matched_count += int(observation['matched'])
                result = _observe(
                    db,
                    rule,
                    symbol,
                    high_timeframe,
                    observation['matched'],
                    values,
                    f'{symbol} 前高反弹结构告警',
                    '价格触及前高，同时 OI 增加且净流出扩大。',
                    trigger_confirmations=trigger_confirmations,
                    recovery_confirmations=recovery_confirmations,
                    state=states.get(symbol),
                    aggregate=True,
                )
                if result.get('state') and result['event_status']:
                    previous = result['previous_values'] or {}
                    events.append({
                        'status': result['event_status'],
                        'state': result['state'],
                        'severity': max(
                            abs(observation['price_distance']) / max(params['retest_tolerance_percent'] / 100, 1e-9),
                            observation['oi_change_1h'] / max(params['min_oi_increase_percent'] / 100, 1e-9),
                            (observation['outflow_growth'] or 0) / max(params['min_outflow_increase_percent'] / 100, 1e-9),
                        ),
                        'triggered': format_structure_retest_trigger(symbol, observation),
                        'recovered': format_structure_retest_recovery(symbol, observation, previous),
                    })
            stages['observation_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            sent += _deliver_evaluation_summary(
                db,
                rule,
                rule_checked,
                events,
                f'规则：多交易所 OI 权重聚合 · {high_timeframe} 前高距离 ≤ {params["retest_tolerance_percent"]:.2f}% · '
                f'OI 1h ≥ +{params["min_oi_increase_percent"]:.2f}% · '
                f'净流出 1h ≥ {params["min_outflow_ratio_percent"]:.2f}% '
                f'且扩大 ≥ {params["min_outflow_increase_percent"]:.2f}%\n'
                f'连续确认 {trigger_confirmations} 次触发 · 连续失配 {recovery_confirmations} 次恢复\n'
                f'数据 {format_notification_time(snapshot_time)}',
            )
            stages['delivery_ms'] += (time.perf_counter() - stage_started) * 1000
        stage_started = time.perf_counter()
        db.commit()
        stages['commit_ms'] += (time.perf_counter() - stage_started) * 1000
        scanned = len(symbols) * len(rules)
        return {
            'status': 'success', 'evaluated': len(rules), 'checked': checked,
            'matched': matched_count, 'sent': sent,
            'metrics': _evaluation_metrics(
                started_at,
                stages,
                symbols=len(symbols),
                scanned=scanned,
                valid_observations=checked,
                skipped=max(0, scanned - checked),
                snapshot_time=snapshot_time,
                rule_configs=rule_configs,
            ),
        }
    except Exception:
        db.rollback()
        logger.exception('前高反弹结构告警评估失败')
        return {
            'status': 'error', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'price oi outflow retest evaluation failed',
            'metrics': _evaluation_metrics(started_at, stages),
        }
    finally:
        if own_session:
            db.close()


def evaluate_job_failure_rules(metadata, session=None, rule_id=None):
    if not config.NOTIFICATIONS_ENABLED:
        return _notifications_disabled_result()
    own_session = session is None
    db = session or get_session()
    started_at = time.perf_counter()
    stages = defaultdict(float)
    try:
        rules = _enabled_rules(db, EVENT_JOB_FAILURE, rule_id=rule_id)
        sent = checked = matched_count = 0
        for rule in rules:
            params = rule.params_json or {}
            required_failures = int(params.get('consecutive_failures', 1))
            events = []
            rule_checked = 0
            job_ids = params.get('job_ids', [])
            stage_started = time.perf_counter()
            states = _load_rule_states(db, rule.id, 'failure', job_ids)
            stages['state_load_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            for job_id in job_ids:
                job = metadata.get(job_id) or {}
                failed = job.get('last_status') == 'error'
                state = states.get(job_id)
                current_failures = (int(state.consecutive_matches or 0) if state else 0) + 1 if failed else 0
                is_match = failed and current_failures >= required_failures
                checked += 1
                rule_checked += 1
                matched_count += int(is_match)
                result = _observe(
                    db, rule, job_id, 'failure', is_match,
                    {'last_status': job.get('last_status'), 'last_error': job.get('last_error'), 'consecutive_failures': current_failures},
                    f'任务 {job_id} 执行失败',
                    f'任务状态为 {job.get("last_status") or "unknown"}；错误：{job.get("last_error") or "未提供"}。',
                    consecutive_matches=current_failures,
                    aggregate=True,
                )
                if result.get('state') and result['event_status']:
                    previous = result['previous_values'] or {}
                    previous_error = previous.get('last_error') or '未提供'
                    events.append({
                        'status': result['event_status'],
                        'state': result['state'],
                        'severity': current_failures / required_failures,
                        'triggered': (
                            f'{job_id}  错误：{job.get("last_error") or "未提供"}'
                            f' · 已连续失败 {current_failures} 次'
                        ),
                        'recovered': (
                            f'{job_id}  当前：执行成功'
                            f' · 之前：{previous_error}'
                        ),
                    })
            stages['observation_ms'] += (time.perf_counter() - stage_started) * 1000
            stage_started = time.perf_counter()
            sent += _deliver_evaluation_summary(
                db, rule, rule_checked, events, f'规则：连续失败 ≥ {required_failures} 次',
            )
            stages['delivery_ms'] += (time.perf_counter() - stage_started) * 1000
        stage_started = time.perf_counter()
        db.commit()
        stages['commit_ms'] += (time.perf_counter() - stage_started) * 1000
        return {
            'status': 'success', 'evaluated': len(rules), 'checked': checked,
            'matched': matched_count, 'sent': sent,
            'metrics': _evaluation_metrics(started_at, stages),
        }
    except Exception:
        db.rollback()
        logger.exception('任务失败告警评估失败')
        return {
            'status': 'error', 'evaluated': 0, 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'job failure evaluation failed',
            'metrics': _evaluation_metrics(started_at, stages),
        }
    finally:
        if own_session:
            db.close()


def evaluate_rule(rule, session=None, metadata=None):
    if rule.event_type == EVENT_COINGLASS_GLOBAL_ASSET:
        return evaluate_coinglass_global_asset_rules(session=session, rule_id=rule.id)
    if rule.event_type == EVENT_FUNDING_RATE:
        return evaluate_funding_rate_rules(session=session, rule_id=rule.id)
    if rule.event_type == EVENT_PRICE_VOLUME:
        return evaluate_price_volume_rules(session=session, rule_id=rule.id)
    if rule.event_type == EVENT_TRADE_OPPORTUNITY:
        return evaluate_trade_opportunity_rules(session=session, rule_id=rule.id)
    if rule.event_type == EVENT_PRICE_OI_OUTFLOW_RETEST:
        return evaluate_price_oi_outflow_retest_rules(session=session, rule_id=rule.id)
    return evaluate_job_failure_rules(metadata or {}, session=session, rule_id=rule.id)


def evaluate_rule_with_run(rule, trigger_source, session=None, metadata=None):
    """Evaluate one rule and persist the same observable run for every source."""
    own_session = session is None
    db = session or get_session()
    run = None
    lease_connection = None
    rule_lease_connection = None
    try:
        AlertEvaluationMetric.__table__.create(bind=db.get_bind(), checkfirst=True)
        run = AlertEvaluationRun(
            rule_id=rule.id,
            trigger_source=trigger_source,
            status='running',
            started_at=now_ms(),
        )
        db.add(run)
        db.commit()

        lease_acquired, lease_connection = acquire_evaluation_run_lease(db, run.id)
        if not lease_acquired:
            raise RuntimeError('unable to acquire evaluation run lease')
        rule_lease_acquired, rule_lease_connection = _acquire_evaluation_lease(
            db, f'coinx_alert_rule_{rule.id}',
        )
        if not rule_lease_acquired:
            run.status = 'skipped'
            run.error_message = 'another evaluation for this rule is still running'
            run.completed_at = now_ms()
            db.commit()
            return {
                'status': 'skipped', 'checked': 0, 'matched': 0, 'sent': 0,
                'error': run.error_message, 'run_id': run.id,
            }

        result = evaluate_rule(rule, session=db, metadata=metadata)
        if not _persist_evaluation_run_result(db.get_bind(), run.id, result):
            raise RuntimeError('unable to finalize alert evaluation run')
        result['run_id'] = run.id
        return result
    except Exception as exc:
        db.rollback()
        if run is not None:
            _persist_evaluation_run_result(
                db.get_bind(), run.id,
                {'status': 'error', 'checked': 0, 'matched': 0, 'sent': 0},
                error_message=str(exc)[:500],
            )
        logger.exception('%s alert evaluation failed: rule=%s', trigger_source, rule.id)
        return {
            'status': 'error', 'checked': 0, 'matched': 0, 'sent': 0,
            'error': 'rule evaluation failed', 'run_id': run.id if run else None,
        }
    finally:
        _release_evaluation_lease(rule_lease_connection, f'coinx_alert_rule_{rule.id}' if run else None)
        if run is not None:
            release_evaluation_run_lease(run.id, lease_connection)
        if own_session:
            db.close()


def evaluate_scheduled_rules(event_type, metadata=None):
    """Evaluate enabled rules for a scheduler event, recording one run per rule."""
    db = get_session()
    try:
        rules = _enabled_rules(db, event_type)
        results = [
            evaluate_rule_with_run(rule, 'scheduled', session=db, metadata=metadata)
            for rule in rules
        ]
        return {
            'status': 'error' if any(result['status'] == 'error' for result in results) else 'success',
            'evaluated': len(results),
            'checked': sum(result.get('checked', 0) for result in results),
            'matched': sum(result.get('matched', 0) for result in results),
            'sent': sum(result.get('sent', 0) for result in results),
            'runs': results,
        }
    finally:
        db.close()
