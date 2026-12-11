from cryptography.fernet import Fernet
import sys
import json
from types import SimpleNamespace

from flask import Flask
from sqlalchemy import event
import werkzeug
import pytest

from coinx import config, notifications
from coinx.models import (
    AlertEvaluationMetric,
    AlertEvaluationRun,
    AlertRule,
    AlertRuleChannel,
    AlertState,
    MarketFundingRate,
    MarketKline,
    MarketTickers,
    NotificationChannel,
    NotificationDelivery,
)
from coinx.web.routes.api_notifications import api_notifications_bp
from coinx.web.routes.pages import pages_bp


def configure_notifications(monkeypatch):
    monkeypatch.setattr(config, 'NOTIFICATIONS_ENABLED', True)
    monkeypatch.setattr(config, 'NOTIFICATION_ENCRYPTION_KEY', Fernet.generate_key().decode())
    monkeypatch.setattr(config, 'NOTIFICATION_ENCRYPTION_KEY_VERSION', 'v1')
    monkeypatch.setattr(notifications, 'send_apprise', lambda *args, **kwargs: True)


def create_channel(db):
    channel = NotificationChannel(
        name='telegram',
        channel_type='apprise',
        config_encrypted=notifications.encrypt_apprise_url('json://example.test/coinx'),
        key_version='v1',
        enabled=True,
    )
    db.add(channel)
    db.flush()
    return channel


def create_rule(db, channel, event_type, scope_type, params, scope=None):
    rule = AlertRule(
        name=f'rule-{event_type}',
        event_type=event_type,
        scope_type=scope_type,
        scope_json=scope or {},
        params_json=params,
        cooldown_seconds=0,
        recovery_enabled=True,
        enabled=True,
    )
    db.add(rule)
    db.flush()
    db.add(AlertRuleChannel(rule_id=rule.id, channel_id=channel.id))
    db.commit()
    return rule


def test_coinglass_summary_includes_current_counts_and_asset_details(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr(notifications, 'now_ms', lambda: 301001)
    channel = create_channel(db_session)
    conditions = [
        {'metric': 'oi_market_cap_ratio', 'direction': 'positive', 'threshold': 0.6},
        {'metric': 'h4_oi_change', 'direction': 'positive', 'threshold': 5},
        {'metric': 'h24_oi_change', 'direction': 'positive', 'threshold': 30},
    ]
    rule = create_rule(db_session, channel, notifications.EVENT_COINGLASS_GLOBAL_ASSET,
                       'global_assets', {'conditions': conditions, 'match_mode': 'all', 'recovery_confirmations': 1})
    rule.name = '起量筛选'
    db_session.commit()
    asset = {'snapshot_time': 1000, 'oi_market_cap_ratio': 1.11, 'h4_oi_change': 268.98,
             'h24_oi_change': 465.39, 'price': 0.04002, 'h24_price_change': 12.34,
             'open_interest': 20_850_000, 'market_cap': 18_850_000,
             'avg_funding_rate': 0.0044, 'binance_account_long_short_ratio': 1.234,
             'binance_top_account_long_short_ratio': 1.567,
             'binance_top_position_long_short_ratio': 1.678}
    assets = {'BTC': dict(asset), 'ETH': dict(asset)}
    monkeypatch.setattr(notifications, 'load_latest_global_assets', lambda **kwargs: assets)

    assert notifications.evaluate_coinglass_global_asset_rules(session=db_session)['sent'] == 1
    assets.clear()
    assets.update({'BTC': dict(asset), 'ETH': {**asset, 'h4_oi_change': 0}, 'SHELL': dict(asset)})
    assert notifications.evaluate_coinglass_global_asset_rules(session=db_session)['sent'] == 1
    assert notifications.evaluate_coinglass_global_asset_rules(session=db_session)['sent'] == 0

    delivery = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id.desc()).first()
    body = delivery.payload_json['message']['body']
    assert delivery.payload_json['message']['title'] == '📊 起量筛选 · 状态更新'
    assert '异常币种：SHELL' in body
    assert '新增异常 ·' not in body
    assert '1. SHELL\n持仓/市值' in body
    assert 'SHELL\n持仓/市值  ： 1.11\n持仓（4h） ： +268.98%\n持仓（24h）： +465.39%' in body
    assert '价格       ： $0.04002\n价格（24h）： +12.34%\n持仓       ： $20.85M\n市值       ： $18.85M' in body
    assert '资金费率   ： +0.0044%\n账户多空比：1.234\n大户账户多空比：1.567\n大户持仓多空比：1.678' in body
    assert '本轮恢复 · 1 个\nETH' in body
    assert '恢复项：持仓（4h）当前 +0.00%' in body
    assert '恢复判据：持仓（4h）已不再满足 ≥ +5.00%' in body
    assert '触发值：持仓（4h） +268.98%' in body
    assert '当前快照：持仓/市值 1.11 · 价格 $0.04002 · 价格（24h） +12.34% · 持仓 $20.85M · 市值 $18.85M · 资金费率 +0.0044% · 账户多空比：1.234\n大户账户多空比：1.567\n大户持仓多空比：1.678' in body
    assert '筛选条件：持仓/市值 ≥ 0.6 且 持仓（4h） ≥ 5% 且 持仓（24h） ≥ 30%' in body
    assert '本轮：检查 3 · 当前异常 2 · 新触发 1 · 恢复 1' in body
    assert body.rstrip().endswith('推送时间：1970-01-01 08:05:01 ⚠')
    assert delivery.payload_json['matched'] == 2


def test_coinglass_recovery_only_uses_recovery_title(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session,
        channel,
        notifications.EVENT_COINGLASS_GLOBAL_ASSET,
        'global_assets',
        {
            'metric': 'h4_oi_change',
            'direction': 'positive',
            'threshold': 5,
            'recovery_confirmations': 1,
        },
    )
    rule.name = '恢复模板'
    db_session.commit()
    assets = {
        'ETH': {
            'snapshot_time': 1000,
            'h4_oi_change': 10,
            'oi_market_cap_ratio': 1.1,
            'price': 100,
            'open_interest': 2_000_000,
            'market_cap': 10_000_000,
        },
    }
    monkeypatch.setattr(notifications, 'load_latest_global_assets', lambda **kwargs: assets)

    assert notifications.evaluate_coinglass_global_asset_rules(session=db_session)['sent'] == 1
    assets['ETH']['h4_oi_change'] = 0
    assert notifications.evaluate_coinglass_global_asset_rules(session=db_session)['sent'] == 1

    delivery = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id.desc()).first()
    body = delivery.payload_json['message']['body']
    assert delivery.payload_json['message']['title'] == '✅ 恢复模板 · 已恢复 1 个'
    assert '新增异常' not in body
    assert '本轮恢复 · 1 个\nETH' in body
    assert '触发资产：' not in body


def test_coinglass_recovery_formats_negative_and_absolute_conditions():
    text = notifications._format_coinglass_recovery(
        'BTC',
        {},
        [
            {
                'metric': 'h1_oi_change', 'value': -2, 'threshold': 5,
                'direction': 'negative', 'matched': False,
            },
            {
                'metric': 'avg_funding_rate', 'value': 0.02, 'threshold': 0.1,
                'direction': 'absolute', 'matched': False,
            },
        ],
        {
            'conditions': [
                {
                    'metric': 'h1_oi_change', 'value': -6, 'threshold': 5,
                    'direction': 'negative', 'matched': True,
                },
                {
                    'metric': 'avg_funding_rate', 'value': 0.2, 'threshold': 0.1,
                    'direction': 'absolute', 'matched': True,
                },
            ],
        },
    )

    assert '恢复项：持仓（1h）当前 -2.00%；|资金费率|当前 0.0200%' in text
    assert '恢复判据：持仓（1h）已不再满足 ≤ -5.00%；|资金费率|已不再满足 ≥ 0.1000%' in text
    assert '触发值：持仓（1h） -6.00%；|资金费率| 0.2000%' in text


def test_coinglass_message_formats_missing_and_selected_metrics():
    conditions = [
        {'metric': 'h1_oi_change', 'direction': 'negative', 'threshold': 5},
        {'metric': 'avg_funding_rate', 'direction': 'absolute', 'threshold': 0.1},
    ]
    text = notifications._format_coinglass_asset('BTC', {'h1_oi_change': -5, 'avg_funding_rate': 0}, conditions)
    assert '持仓/市值  ： --' in text
    assert '持仓（1h） ： -5.00%' in text
    assert '资金费率   ： +0.0000%' in text
    assert notifications._format_coinglass_conditions(conditions, 'any') == (
        '筛选条件：持仓（1h） ≤ -5% 或 |资金费率| ≥ 0.1%'
    )
    price_text = notifications._format_coinglass_asset(
        'BTC', {'h24_price_change': 20}, [{'metric': 'h24_price_change'}],
    )
    assert '价格（24h）： +20.00%' in price_text
    assert '持仓/市值  ： --' in price_text
    assert notifications._format_coinglass_asset_value('oi_market_cap_ratio', 0.6001) == '0.6001'
    assert notifications._format_coinglass_long_short_ratios({
        'binance_account_long_short_ratio': 1.2345,
        'binance_top_account_long_short_ratio': None,
        'binance_top_position_long_short_ratio': 1.6789,
    }) == '账户多空比：1.234\n大户账户多空比：--\n大户持仓多空比：1.679'
    assert notifications._format_coinglass_conditions([
        {'metric': 'market_cap', 'direction': 'positive', 'threshold': 123456789.12},
    ], 'all') == '筛选条件：市值 ≥ 123456789.12'


def test_coinglass_telegram_bolds_assets_and_escapes_html(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(db_session, channel, notifications.EVENT_COINGLASS_GLOBAL_ASSET, 'global_assets', {})
    sent = []
    monkeypatch.setattr(notifications, 'apprise_target_type', lambda _: 'Telegram')
    monkeypatch.setattr(notifications, 'send_apprise', lambda *args, **kwargs: sent.append((args, kwargs)))
    events = [
        {'status': 'triggered', 'symbol': 'A<&', 'triggered': 'A<&\n价格：$1', 'severity': 1},
        {'status': 'recovered', 'symbol': 'B&', 'recovered': 'B& 当前 1 · 之前 2', 'severity': 1},
    ]

    assert notifications._deliver_evaluation_summary(
        db_session, rule, 2, events, '筛选条件：价格 ≥ 1', matched_count=1, recovered_count=1,
    ) == 1
    args, kwargs = sent[0]
    assert kwargs == {'body_format': 'html'}
    assert '<a href="bnc://app.binance.com/markets/marketsDetail?at=futures&amp;symbol=A%3C%26USDT"><b>A&lt;&amp;</b></a>\n<code>价格：$1</code>' in args[2]
    assert '<a href="bnc://app.binance.com/markets/marketsDetail?at=futures&amp;symbol=B%26USDT"><b>B&amp;</b></a> 当前 1 · 之前 2' in args[2]
    assert '筛选条件：价格 ≥ 1' in args[2]
    delivery = db_session.query(NotificationDelivery).one()
    assert 'A<&\n价格：$1' in delivery.payload_json['message']['body']
    assert delivery.payload_json['message']['body_html'] == args[2]


def test_coinglass_telegram_symbol_link_keeps_display_name():
    assert notifications._format_coinglass_telegram_symbol('BTC') == (
        '<a href="bnc://app.binance.com/markets/marketsDetail?at=futures&amp;symbol=BTCUSDT">BTC</a>'
    )


def test_coinglass_non_telegram_keeps_plain_text(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(db_session, channel, notifications.EVENT_COINGLASS_GLOBAL_ASSET, 'global_assets', {})
    sent = []
    monkeypatch.setattr(notifications, 'apprise_target_type', lambda _: 'Bark')
    monkeypatch.setattr(notifications, 'send_apprise', lambda *args, **kwargs: sent.append((args, kwargs)))
    notifications._deliver_evaluation_summary(
        db_session, rule, 1,
        [{'status': 'triggered', 'symbol': 'BTC', 'triggered': 'BTC\n价格：$1'}],
        '筛选条件：价格 ≥ 1', matched_count=1, recovered_count=0,
    )
    args, kwargs = sent[0]
    assert 'BTC\n价格：$1' in args[2]
    assert 'bnc://' not in args[2]
    assert '<b>' not in args[2]
    assert kwargs == {}


def test_send_apprise_preserves_html_body_and_escapes_title(monkeypatch):
    sent = []

    class FakeApprise:
        def add(self, url):
            return True

        def notify(self, **kwargs):
            sent.append(kwargs)
            return True

    monkeypatch.setitem(sys.modules, 'apprise', SimpleNamespace(
        Apprise=FakeApprise, NotifyType=SimpleNamespace(INFO='info'),
    ))
    notifications.send_apprise('tgram://test', '规则 <A&B>', '<b>BTC</b>', body_format='html')
    assert sent[0]['title'] == '规则 &lt;A&amp;B&gt;'
    assert sent[0]['body'] == '<b>BTC</b>'
    assert sent[0]['body_format'] == 'html'


def test_telegram_keeps_aligned_spaces_in_monospace_block(monkeypatch):
    pytest.importorskip('apprise')
    import apprise.plugins.telegram as telegram

    sent = []
    monkeypatch.setattr(telegram.requests, 'post', lambda url, data, **kwargs: (
        sent.append(json.loads(data)) or SimpleNamespace(status_code=200)
    ))
    asset = notifications._format_coinglass_asset('SHELL', {
        'oi_market_cap_ratio': 1.11, 'h4_oi_change': 268.98,
    }, [])
    symbol, _, details = asset.partition('\n')
    details = notifications._format_coinglass_telegram_details(details)
    notifications.send_apprise(
        'tgram://123456:abcdefg/123456', '测试', f'<b>{symbol}</b>\n{details}',
        body_format='html',
    )
    assert sent[0]['parse_mode'] == 'HTML'
    assert '<b>SHELL</b>' in sent[0]['text']
    assert '<code>持仓/市值  ： 1.11</code>\n<code>持仓（4h） ： +268.98%</code>' in sent[0]['text']
    assert '<code>价格      </code>\u2009<code>： --</code>' in sent[0]['text']
    assert '<code>价格（24h）： --</code>' in sent[0]['text']
    assert '<code>持仓      </code>\u2009<code>： --</code>' in sent[0]['text']
    assert '<code>市值      </code>\u2009<code>： --</code>' in sent[0]['text']


def test_channel_url_is_encrypted_and_not_deterministic(monkeypatch):
    configure_notifications(monkeypatch)
    first = notifications.encrypt_apprise_url('tgram://token/chat')
    second = notifications.encrypt_apprise_url('tgram://token/chat')

    assert first != second
    channel = type('Channel', (), {'config_encrypted': first})()
    assert notifications.decrypt_apprise_url(channel) == 'tgram://token/chat'


def test_notification_time_is_fixed_to_china_standard_time():
    assert notifications.format_notification_time(0) == '1970-01-01 08:00:00'


def test_disabled_notification_evaluation_explains_global_switch(db_session, monkeypatch):
    monkeypatch.setattr(config, 'NOTIFICATIONS_ENABLED', False)

    result = notifications.evaluate_price_oi_outflow_retest_rules(session=db_session)

    assert result['status'] == 'disabled'
    assert result['reason'] == 'notifications_disabled'
    assert 'NOTIFICATIONS_ENABLED=true' in result['error']
    assert '重启服务' in result['error']


def test_disabled_evaluation_persists_explanation_in_run(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_PRICE_OI_OUTFLOW_RETEST,
        'structure_retests', {},
    )
    monkeypatch.setattr(config, 'NOTIFICATIONS_ENABLED', False)

    result = notifications.evaluate_rule_with_run(rule, 'manual', session=db_session)

    run = db_session.query(AlertEvaluationRun).filter_by(id=result['run_id']).one()
    assert run.status == 'disabled'
    assert run.error_message == result['error']


def test_trade_opportunity_rule_requires_ordered_positive_stop_range():
    payload = {
        'name': 'actionable',
        'event_type': notifications.EVENT_TRADE_OPPORTUNITY,
        'scope_type': 'trade_opportunities',
        'scope': {},
        'params': {'min_stop_loss_percent': 2, 'max_stop_loss_percent': 8},
    }

    validated = notifications.validate_rule_payload(payload)

    assert validated['params_json'] == {
        'min_stop_loss_percent': 2.0,
        'max_stop_loss_percent': 8.0,
        'trigger_confirmations': 2,
        'recovery_confirmations': 3,
        'better_entry_threshold': 0.5,
        'better_entry_unit': 'r',
    }
    for params in (
        {},
        {'min_stop_loss_percent': 0, 'max_stop_loss_percent': 8},
        {'min_stop_loss_percent': 8, 'max_stop_loss_percent': 2},
        {'min_stop_loss_percent': 2, 'max_stop_loss_percent': 8, 'trigger_confirmations': 0},
        {'min_stop_loss_percent': 2, 'max_stop_loss_percent': 8, 'recovery_confirmations': 13},
        {'min_stop_loss_percent': 2, 'max_stop_loss_percent': 8, 'better_entry_threshold': -0.1},
        {'min_stop_loss_percent': 2, 'max_stop_loss_percent': 8, 'better_entry_unit': 'percent'},
    ):
        invalid = {**payload, 'params': params}
        try:
            notifications.validate_rule_payload(invalid)
        except notifications.NotificationConfigError:
            pass
        else:
            raise AssertionError('expected invalid stop-loss range to fail validation')


def test_structure_retest_rule_uses_documented_defaults():
    payload = {
        'name': '前高反弹结构',
        'event_type': notifications.EVENT_PRICE_OI_OUTFLOW_RETEST,
        'scope_type': 'structure_retests',
        'scope': {},
        'params': {},
    }

    validated = notifications.validate_rule_payload(payload)

    assert validated['params_json'] == {
        'high_timeframe': '1h',
        'retest_tolerance_percent': 0.3,
        'min_oi_increase_percent': 1.0,
        'min_outflow_ratio_percent': 0.5,
        'min_outflow_increase_percent': 20.0,
        'trigger_confirmations': 2,
        'recovery_confirmations': 3,
    }


def test_structure_retest_aggregates_exchange_metrics_by_open_interest_weight():
    row = {
        'current_price': 101,
        'exchange_scores': [
            {
                'exchange': 'binance',
                'weight': 0.75,
                'current_price': 100,
                'previous_high_1h': 100,
                'previous_high_1h_time': 1,
                'price_change_1h': 0.01,
                'oi_change_1h': 0.02,
                'flow_ratio_1h': -0.018,
                'previous_flow_ratio_1h': -0.01,
            },
            {
                'exchange': 'okx',
                'weight': 0.25,
                'current_price': 104,
                'previous_high_1h': 104,
                'previous_high_1h_time': 2,
                'price_change_1h': 0.02,
                'oi_change_1h': 0.04,
                'flow_ratio_1h': -0.022,
                'previous_flow_ratio_1h': -0.014,
            },
        ],
    }

    metric = notifications._aggregate_structure_metric(row)

    assert metric['exchange'] == 'aggregated'
    assert metric['current_price'] == 101
    assert metric['previous_high_1h'] == 101
    assert metric['previous_high_1h_time'] == 1
    assert metric['price_change_1h'] == 0.0125
    assert metric['oi_change_1h'] == 0.025
    assert round(metric['flow_ratio_1h'], 10) == -0.019
    assert round(metric['previous_flow_ratio_1h'], 10) == -0.011


def _trade_opportunity(symbol, entry_state='可做多', stop_percent=-2, plan_status='ready', space_status='adequate'):
    return {
        'symbol': symbol,
        'entry_state': entry_state,
        'trend_state': '强多趋势',
        'current_price': 100,
        'entry_score': 70,
        'trend_score': 45,
        'timing_score': 25,
        'risk_score': 0,
        'risk_reasons': ['资金费率过热'],
        'trade_plan': {
            'status': plan_status,
            'space_status': space_status,
            'entry_price': 100,
            'stop_loss': 98,
            'stop_loss_percent': stop_percent,
            'tp1': 104,
            'tp2': 108,
            'tp3': 112,
            'tp1_percent': 4,
            'tp2_percent': 8,
            'tp3_percent': 12,
            'tp1_r': 2,
            'tp2_r': 4,
            'tp3_r': 6,
        },
    }


def _structure_retest_row(symbol='BTCUSDT', **overrides):
    metric = {
        'exchange': 'binance',
        'current_price': 99.8,
        'previous_high_1h': 100,
        'previous_high_1h_time': 1_700_000_000_000,
        'price_change_1h': 0.01,
        'oi_change_1h': 0.02,
        'flow_ratio_1h': -0.018,
        'previous_flow_ratio_1h': -0.01,
    }
    metric.update(overrides)
    return {'symbol': symbol, 'exchange_scores': [metric]}


def test_structure_retest_alert_requires_all_conditions_and_recovers(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session,
        channel,
        notifications.EVENT_PRICE_OI_OUTFLOW_RETEST,
        'structure_retests',
        {
            'high_timeframe': '1h',
            'retest_tolerance_percent': 0.3,
            'min_oi_increase_percent': 1,
            'min_outflow_ratio_percent': 0.5,
            'min_outflow_increase_percent': 20,
            'trigger_confirmations': 1,
            'recovery_confirmations': 1,
        },
    )
    snapshots = [
        [_structure_retest_row(exchange='okx')],
        [_structure_retest_row(exchange='okx', current_price=101)],
        [_structure_retest_row(exchange='okx')],
    ]
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {'data': snapshots.pop(0), 'cache_update_time': 1_700_000_000_000},
    )

    first = notifications.evaluate_price_oi_outflow_retest_rules(session=db_session, rule_id=rule.id)
    recovered = notifications.evaluate_price_oi_outflow_retest_rules(session=db_session, rule_id=rule.id)
    reentered = notifications.evaluate_price_oi_outflow_retest_rules(session=db_session, rule_id=rule.id)

    assert [(result['checked'], result['matched'], result['sent']) for result in (first, recovered, reentered)] == [
        (1, 1, 1),
        (1, 0, 1),
        (1, 1, 1),
    ]
    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id).all()
    assert [item.payload_json['message']['title'] for item in deliveries] == [
        '🔴 前高反弹结构告警', '✅ 前高反弹结构告警已恢复', '🔴 前高反弹结构告警',
    ]
    assert 'OI 1h +2.00%' in deliveries[0].payload_json['message']['body']
    assert '净流出 1h 1.80% · 较前一小时 +80.00%' in deliveries[0].payload_json['message']['body']


def test_structure_retest_alert_does_not_match_after_price_breaks_above_high(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session,
        channel,
        notifications.EVENT_PRICE_OI_OUTFLOW_RETEST,
        'structure_retests',
        {
            'high_timeframe': '1h',
            'retest_tolerance_percent': 3,
            'min_oi_increase_percent': 1,
            'min_outflow_ratio_percent': 0.5,
            'min_outflow_increase_percent': 20,
            'trigger_confirmations': 1,
            'recovery_confirmations': 1,
        },
    )
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {
            'data': [_structure_retest_row(current_price=101)],
            'cache_update_time': 1_700_000_000_000,
        },
    )

    result = notifications.evaluate_price_oi_outflow_retest_rules(session=db_session, rule_id=rule.id)

    assert result['checked'] == 1
    assert result['matched'] == 0
    assert result['sent'] == 0


def test_structure_retest_alert_does_not_match_when_one_condition_fails(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session,
        channel,
        notifications.EVENT_PRICE_OI_OUTFLOW_RETEST,
        'structure_retests',
        {'trigger_confirmations': 1, 'recovery_confirmations': 1},
    )
    rows = [
        _structure_retest_row(current_price=101),
        _structure_retest_row(oi_change_1h=0.005),
        _structure_retest_row(flow_ratio_1h=-0.011),
    ]
    snapshots = [[row] for row in rows]
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {'data': snapshots.pop(0), 'cache_update_time': 1_700_000_000_000},
    )

    results = [
        notifications.evaluate_price_oi_outflow_retest_rules(session=db_session, rule_id=rule.id)
        for _ in range(3)
    ]

    assert [result['matched'] for result in results] == [0, 0, 0]
    assert [result['sent'] for result in results] == [0, 0, 0]


def test_trade_opportunity_message_uses_safe_placeholders_for_missing_optional_values():
    body = notifications.format_trade_opportunity_trigger(
        'BTCUSDT',
        {
            'entry_state': '可做多',
            'current_price': None,
            'entry_score': None,
            'trend_score': None,
            'timing_score': None,
            'risk_score': None,
            'risk_reasons': [],
        },
        {
            'entry_price': None,
            'stop_loss': None,
            'stop_loss_percent': None,
            'tp1': None,
            'tp1_percent': None,
            'tp1_r': None,
            'tp2': None,
            'tp2_percent': None,
            'tp2_r': None,
            'tp3': None,
            'tp3_percent': None,
            'tp3_r': None,
        },
    )

    assert '现价 -' in body
    assert '止损 -（距离 -）' in body
    assert '目标1 -（距离 - · -）\n目标2 -（距离 - · -）\n目标3 -（距离 - · -）' in body
    assert '信号评分：入场 - · 趋势 - · 时机 - · 风险 -' in body
    assert '风险提示' not in body
    assert 'None' not in body


def test_trade_opportunity_message_preserves_price_precision_and_shows_target_distance():
    body = notifications.format_trade_opportunity_trigger(
        'ZESTUSDT',
        {
            'entry_state': '可做空',
            'current_price': 0.139610241234,
            'entry_score': -73.3,
            'trend_score': -43.3,
            'timing_score': -30,
            'risk_score': 0,
            'risk_reasons': [],
        },
        {
            'entry_price': 0.139690000123,
            'stop_loss': 0.14775179,
            'stop_loss_percent': -5.77,
            'tp1': 0.11918,
            'tp1_percent': -14.69,
            'tp1_r': 2.5441,
            'tp2': 0.11550464,
            'tp2_percent': -17.32,
            'tp2_r': 3,
            'tp3': 0.10744286,
            'tp3_percent': -23.10,
            'tp3_r': 4,
        },
    )

    assert '🔴 ZEST · 可做空' in body
    assert '现价 0.139610241234' in body
    assert '入场 0.139690000123' in body
    assert '目标1 0.11918（距离 14.69% · 2.5441R）' in body
    assert '目标2 0.11550464（距离 17.32% · 3R）' in body


def test_trade_opportunity_rule_matches_strict_actionable_range_and_recovers(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_TRADE_OPPORTUNITY, 'trade_opportunities',
        {
            'min_stop_loss_percent': 2,
            'max_stop_loss_percent': 8,
            'trigger_confirmations': 1,
            'recovery_confirmations': 1,
        },
    )
    snapshots = [
        [
            _trade_opportunity('BTCUSDT', stop_percent=-2),
            _trade_opportunity('ETHUSDT', entry_state='可做空', stop_percent=-8),
            _trade_opportunity('SOLUSDT', entry_state='等待回踩', stop_percent=-3),
            _trade_opportunity('XRPUSDT', stop_percent=-3, space_status='insufficient'),
            _trade_opportunity('DOGEUSDT', stop_percent=-9),
        ],
        [
            _trade_opportunity('BTCUSDT', entry_state='观望', stop_percent=-2),
            _trade_opportunity('ETHUSDT', entry_state='可做空', stop_percent=-8),
            _trade_opportunity('SOLUSDT', entry_state='等待回踩', stop_percent=-3),
            _trade_opportunity('XRPUSDT', stop_percent=-3, space_status='insufficient'),
            _trade_opportunity('DOGEUSDT', stop_percent=-9),
        ],
        [
            _trade_opportunity('BTCUSDT', stop_percent=-2),
            _trade_opportunity('ETHUSDT', entry_state='可做空', stop_percent=-8),
            _trade_opportunity('SOLUSDT', entry_state='等待回踩', stop_percent=-3),
            _trade_opportunity('XRPUSDT', stop_percent=-3, space_status='insufficient'),
            _trade_opportunity('DOGEUSDT', stop_percent=-9),
        ],
    ]
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {'data': snapshots.pop(0), 'cache_update_time': 1_700_000_000_000},
    )

    first = notifications.evaluate_trade_opportunity_rules(session=db_session, rule_id=rule.id)
    repeated = notifications.evaluate_trade_opportunity_rules(session=db_session, rule_id=rule.id)
    reentered = notifications.evaluate_trade_opportunity_rules(session=db_session, rule_id=rule.id)

    assert (first['checked'], first['matched'], first['sent']) == (5, 2, 1)
    assert (repeated['matched'], repeated['sent']) == (1, 1)
    assert (reentered['matched'], reentered['sent']) == (2, 1)
    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id).all()
    assert [item.payload_json['message']['title'] for item in deliveries] == [
        '📣 可做交易机会 · 2 个', '❌ 可做交易机会已退出 · 1 个', '📣 可做交易机会 · 1 个',
    ]
    first_body = deliveries[0].payload_json['message']['body']
    assert '1️⃣\n🟢 BTC · 可做多' in first_body
    assert '止损 98（距离 2.00%）' in first_body
    assert '目标1 104（距离 4.00% · 2R）\n目标2 108（距离 8.00% · 4R）\n目标3 112（距离 12.00% · 6R）' in first_body
    assert '信号评分：入场 70.0 · 趋势 45.0 · 时机 25.0 · 风险 0.0' in first_body
    assert '风险提示：资金费率过热' in first_body
    assert '规则：严格可做 · 止损范围 2%–8%' in first_body
    assert '扫描 5 · 当前机会 2 · 更优更新 0 · 已恢复 0' in first_body
    assert 'BTC · 当前 观望' in deliveries[1].payload_json['message']['body']
    assert '之前止损距离 2.00%' in deliveries[1].payload_json['message']['body']
    assert 'SOLUSDT' not in deliveries[0].payload_json['message']['body']


def test_trade_opportunity_rule_debounces_trigger_and_recovery(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_TRADE_OPPORTUNITY, 'trade_opportunities',
        {
            'min_stop_loss_percent': 2,
            'max_stop_loss_percent': 8,
            'trigger_confirmations': 2,
            'recovery_confirmations': 3,
        },
    )
    snapshots = [
        [_trade_opportunity('BTCUSDT')],
        [_trade_opportunity('BTCUSDT')],
        [_trade_opportunity('BTCUSDT', entry_state='观望')],
        [_trade_opportunity('BTCUSDT')],
        [_trade_opportunity('BTCUSDT', entry_state='观望')],
        [_trade_opportunity('BTCUSDT', entry_state='观望')],
        [_trade_opportunity('BTCUSDT', entry_state='观望')],
    ]
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {'data': snapshots.pop(0), 'cache_update_time': 1_700_000_000_000},
    )

    results = [
        notifications.evaluate_trade_opportunity_rules(session=db_session, rule_id=rule.id)
        for _ in range(7)
    ]

    assert [result['sent'] for result in results] == [0, 1, 0, 0, 0, 0, 1]
    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id).all()
    assert [delivery.payload_json['message']['title'] for delivery in deliveries] == [
        '📣 可做交易机会 · 1 个', '❌ 可做交易机会已退出 · 1 个',
    ]
    assert '连续确认 2 次触发 · 连续失配 3 次退出' in deliveries[0].payload_json['message']['body']


def test_trade_opportunity_rule_notifies_only_materially_better_entries(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_TRADE_OPPORTUNITY, 'trade_opportunities',
        {
            'min_stop_loss_percent': 2,
            'max_stop_loss_percent': 8,
            'trigger_confirmations': 1,
            'recovery_confirmations': 3,
            'better_entry_threshold': 0.5,
            'better_entry_unit': 'r',
        },
    )
    improved = _trade_opportunity('BTCUSDT')
    improved['current_price'] = 98
    improved['trade_plan'].update({'entry_price': 98, 'stop_loss': 96})
    snapshots = [[_trade_opportunity('BTCUSDT')], [improved], [improved]]
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {'data': snapshots.pop(0), 'cache_update_time': 1_700_000_000_000},
    )

    results = [
        notifications.evaluate_trade_opportunity_rules(session=db_session, rule_id=rule.id)
        for _ in range(3)
    ]

    assert [result['sent'] for result in results] == [1, 1, 0]
    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id).all()
    assert deliveries[1].payload_json['message']['title'] == '🔄 交易机会更新'
    assert '1️⃣\n🟢 BTC · 可做多 · 更优入场' in deliveries[1].payload_json['message']['body']
    assert '上次入场 100 → 新入场 98' in deliveries[1].payload_json['message']['body']
    assert '改善 2（阈值 0.5R）' in deliveries[1].payload_json['message']['body']


def test_trade_opportunity_rule_supports_manual_evaluation_run(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_TRADE_OPPORTUNITY, 'trade_opportunities',
        {'min_stop_loss_percent': 2, 'max_stop_loss_percent': 8},
    )
    monkeypatch.setattr(
        notifications,
        'get_trade_opportunity_snapshot',
        lambda: {'data': [_trade_opportunity('BTCUSDT', stop_percent=-2)], 'cache_update_time': 1},
    )

    result = notifications.evaluate_rule_with_run(rule, 'manual', session=db_session)

    assert result['status'] == 'success'
    assert result['matched'] == 1
    run = db_session.query(AlertEvaluationRun).filter_by(rule_id=rule.id).one()
    assert (run.trigger_source, run.status, run.matched_count) == ('manual', 'success', 1)


def test_evaluation_run_result_is_persisted_outside_evaluator_session(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )

    monkeypatch.setattr(
        notifications,
        'evaluate_rule',
        lambda *_args, **_kwargs: {
            'status': 'success', 'checked': 3, 'matched': 1, 'sent': 1,
            'metrics': {'duration_ms': 12.5, 'stage_ms': {'snapshot_load_ms': 10}},
        },
    )

    result = notifications.evaluate_rule_with_run(rule, 'manual', session=db_session)

    assert result['status'] == 'success'
    run = db_session.query(AlertEvaluationRun).filter_by(rule_id=rule.id).one()
    assert (run.status, run.checked_count, run.matched_count, run.sent_count) == ('success', 3, 1, 1)
    metric = db_session.query(AlertEvaluationMetric).filter_by(run_id=run.id).one()
    assert metric.metrics_json['duration_ms'] == 12.5


def test_telegram_body_preserves_visual_blank_lines(monkeypatch):
    telegram = type('Channel', (), {})()
    other = type('Channel', (), {})()
    monkeypatch.setattr(
        notifications, 'apprise_target_type',
        lambda channel: 'Telegram' if channel is telegram else 'Bark',
    )

    assert notifications.format_channel_body(telegram, 'first\n\nsecond') == 'first\n\u200b\nsecond'
    assert notifications.format_channel_body(other, 'first\n\nsecond') == 'first\n\nsecond'


def test_funding_rate_alert_triggers_once_then_recovers(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    sent_bodies = []
    monkeypatch.setattr(notifications, 'send_apprise', lambda _url, _title, body: sent_bodies.append(body) or True)
    channel = create_channel(db_session)
    create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute', 'recovery_confirmations': 1},
    )
    rate = MarketFundingRate(symbol='BTCUSDT', period='5m', event_time=100, funding_rate=0.0012, exchange='binance')
    db_session.add(rate)
    db_session.commit()

    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 1
    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 0

    rate.funding_rate = 0.0002
    db_session.commit()
    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 1
    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id.asc()).all()
    assert [delivery.event_status for delivery in deliveries] == ['summary', 'summary']
    assert all(delivery.delivery_status == 'success' for delivery in deliveries)
    assert all(delivery.payload_json['message']['title'] for delivery in deliveries)
    assert all('本轮：检查 1 · 异常 1 · 恢复 0' in body or '本轮：检查 1 · 异常 0 · 恢复 1' in body for body in sent_bodies)
    assert [delivery.payload_json['message']['title'] for delivery in deliveries] == [
        '🔴 资金费率异常',
        '✅ 资金费率已恢复',
    ]
    assert '🔴 当前异常 · 1 个\n1. BTCUSDT  +0.1200%  · 1.20x 阈值' in sent_bodies[0]
    assert '✅ 已恢复 · 1 个\nBTCUSDT  当前 +0.0200%  · 之前 +0.1200%' in sent_bodies[1]
    assert all('时间：' in body for body in sent_bodies)


def test_funding_rate_recovery_requires_configured_confirmations(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute', 'recovery_confirmations': 3},
    )
    rate = MarketFundingRate(symbol='BTCUSDT', period='5m', event_time=100, funding_rate=0.0012, exchange='binance')
    db_session.add(rate)
    db_session.commit()

    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 1
    rate.funding_rate = 0.0002
    db_session.commit()
    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 0
    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 0
    assert notifications.evaluate_funding_rate_rules(session=db_session)['sent'] == 1

    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id.asc()).all()
    assert [delivery.event_status for delivery in deliveries] == ['summary', 'summary']


def test_summary_orders_current_exceptions_and_separates_recoveries(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.005, 'direction': 'absolute'},
    )

    assert notifications._deliver_evaluation_summary(
        db_session, rule, 626,
        [
            {'status': 'triggered', 'severity': 1.02, 'triggered': 'CFXUSDT  -0.5075%  · 1.02x 阈值'},
            {'status': 'recovered', 'severity': 1.34, 'recovered': 'BTCUSDT  当前 +0.0820%  · 之前 +0.1240%'},
            {'status': 'triggered', 'severity': 2.11, 'triggered': 'LAUSDT  -1.0543%  · 2.11x 阈值'},
            {'status': 'triggered', 'severity': 1.29, 'triggered': 'RLCUSDT  -0.6433%  · 1.29x 阈值'},
        ],
        '规则：绝对值 ≥ 0.5000%',
    ) == 1

    delivery = db_session.query(NotificationDelivery).one()
    body = delivery.payload_json['message']['body']
    assert delivery.payload_json['message']['title'] == '📊 资金费率状态更新'
    assert '🔴 当前异常 · 3 个' in body
    assert body.index('1. LAUSDT') < body.index('2. RLCUSDT') < body.index('3. CFXUSDT')
    assert '✅ 已恢复 · 1 个\nBTCUSDT  当前 +0.0820%  · 之前 +0.1240%' in body


def test_price_volume_only_evaluates_current_quote_volume_rank(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    create_rule(
        db_session, channel, notifications.EVENT_PRICE_VOLUME, 'market_rank_top',
        {'period': '5m', 'price_change_threshold': 0.02, 'volume_ratio_threshold': 2, 'direction': 'up'},
        {'rank_type': 'quote_volume', 'limit': 1},
    )
    db_session.add_all([
        MarketTickers(symbol='BTCUSDT', quote_volume=1000, close_time=100),
        MarketTickers(symbol='ETHUSDT', quote_volume=100, close_time=100),
    ])
    for index in range(1, 4):
        db_session.add(MarketKline(
            exchange='binance', symbol='BTCUSDT', period='5m', open_time=index,
            close_time=index + 1, open_price=100, high_price=105, low_price=99,
            close_price=103 if index == 3 else 100, quote_volume=300 if index == 3 else 100,
        ))
        db_session.add(MarketKline(
            exchange='binance', symbol='ETHUSDT', period='5m', open_time=index,
            close_time=index + 1, open_price=100, high_price=105, low_price=99,
            close_price=110, quote_volume=1000,
        ))
    db_session.commit()

    result = notifications.evaluate_price_volume_rules(session=db_session)

    assert result['sent'] == 1
    delivery = db_session.query(NotificationDelivery).one()
    assert delivery.event_status == 'summary'
    assert delivery.payload_json['message']['title'] == '🔴 价格放量异动'
    assert '🔴 当前异常 · 1 个\n1. BTCUSDT  +3.00%  · 3.00x · 103' in delivery.payload_json['message']['body']
    assert '规则：涨跌幅 ≥ +2.00% · 放量 ≥ 2.00x' in delivery.payload_json['message']['body']


def test_price_volume_batches_kline_loading_and_state_initialization(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_PRICE_VOLUME, 'market_rank_top',
        {'period': '5m', 'price_change_threshold': 0.02, 'volume_ratio_threshold': 2, 'direction': 'absolute'},
        {'rank_type': 'quote_volume', 'limit': 3},
    )
    symbols = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']
    for rank, symbol in enumerate(symbols, start=1):
        db_session.add(MarketTickers(symbol=symbol, quote_volume=1000 - rank, close_time=100))
        for index in range(1, 4):
            db_session.add(MarketKline(
                exchange='binance', symbol=symbol, period='5m', open_time=index,
                close_time=index + 1, open_price=100, high_price=105, low_price=99,
                close_price=100, quote_volume=100,
            ))
    db_session.commit()

    kline_selects = []

    def capture_kline_select(_conn, _cursor, statement, _params, _context, _executemany):
        if 'FROM market_klines' in statement:
            kline_selects.append(statement)

    event.listen(db_session.bind, 'before_cursor_execute', capture_kline_select)
    try:
        result = notifications.evaluate_price_volume_rules(session=db_session, rule_id=rule.id)
    finally:
        event.remove(db_session.bind, 'before_cursor_execute', capture_kline_select)

    assert result['status'] == 'success'
    assert len(kline_selects) == 1
    assert result['metrics']['symbols'] == 3
    assert result['metrics']['kline_rows'] == 9
    assert db_session.query(AlertState).filter_by(rule_id=rule.id).count() == 3


def test_observation_skips_cas_when_state_does_not_advance(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    state = notifications._load_rule_states(db_session, rule.id, 'absolute', ['BTCUSDT'])['BTCUSDT']
    updates = []

    def capture_state_update(_conn, _cursor, statement, _params, _context, _executemany):
        if statement.lstrip().upper().startswith('UPDATE ALERT_STATES'):
            updates.append(statement)

    event.listen(db_session.bind, 'before_cursor_execute', capture_state_update)
    try:
        result = notifications._observe(
            db_session, rule, 'BTCUSDT', 'absolute', False, {'funding_rate': 0.0},
            'unused', 'unused', state=state, aggregate=True,
        )
    finally:
        event.remove(db_session.bind, 'before_cursor_execute', capture_state_update)

    assert result == {'event_status': None, 'sent': 0}
    assert updates == []

    notifications._observe(
        db_session, rule, 'BTCUSDT', 'absolute', True, {'funding_rate': 0.01},
        'unused', 'unused', state=state, aggregate=True,
    )
    db_session.expire_all()
    triggered_state = db_session.query(AlertState).filter_by(rule_id=rule.id, subject_key='BTCUSDT').one()
    updates = []
    event.listen(db_session.bind, 'before_cursor_execute', capture_state_update)
    try:
        result = notifications._observe(
            db_session, rule, 'BTCUSDT', 'absolute', True, {'funding_rate': 0.02},
            'unused', 'unused', state=triggered_state, aggregate=True,
        )
    finally:
        event.remove(db_session.bind, 'before_cursor_execute', capture_state_update)

    assert result == {'event_status': None, 'sent': 0}
    assert updates == []


def test_job_failure_requires_configured_consecutive_failures(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    create_rule(
        db_session, channel, notifications.EVENT_JOB_FAILURE, 'system_jobs',
        {'job_ids': ['repair_market_rolling_job', 'collect_funding_rates_job'], 'consecutive_failures': 2},
    )
    metadata = {
        'repair_market_rolling_job': {'last_status': 'error', 'last_error': 'network'},
        'collect_funding_rates_job': {'last_status': 'error', 'last_error': 'timeout'},
    }

    assert notifications.evaluate_job_failure_rules(metadata, session=db_session)['sent'] == 0
    assert notifications.evaluate_job_failure_rules(metadata, session=db_session)['sent'] == 1
    assert notifications.evaluate_job_failure_rules({
        'repair_market_rolling_job': {'last_status': 'success'},
        'collect_funding_rates_job': {'last_status': 'success'},
    }, session=db_session)['sent'] == 1
    deliveries = db_session.query(NotificationDelivery).order_by(NotificationDelivery.id).all()
    assert [item.event_status for item in deliveries] == ['summary', 'summary']
    assert [item.payload_json['message']['title'] for item in deliveries] == [
        '🔴 定时任务执行失败',
        '✅ 定时任务已恢复',
    ]
    assert 'repair_market_rolling_job' in deliveries[0].payload_json['message']['body']
    assert 'collect_funding_rates_job' in deliveries[0].payload_json['message']['body']
    assert 'repair_market_rolling_job  错误：network · 已连续失败 2 次' in deliveries[0].payload_json['message']['body']
    assert 'repair_market_rolling_job  当前：执行成功 · 之前：network' in deliveries[1].payload_json['message']['body']


def test_channel_api_redacts_list_and_reads_edit_url(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    if not hasattr(werkzeug, '__version__'):
        werkzeug.__version__ = '3'
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)
    client = app.test_client()

    channel_response = client.post('/api/notification-channels', json={
        'name': 'ops', 'url': 'json://example.test/coinx', 'enabled': True,
    })
    assert channel_response.status_code == 201
    assert 'example.test' not in channel_response.get_data(as_text=True)
    channel = channel_response.get_json()['data']
    assert channel['configured'] is True
    assert channel['apprise_type'] == 'JSON Webhook'
    assert 'url' not in channel

    url_response = client.get(f"/api/notification-channels/{channel['id']}/url")
    assert url_response.status_code == 200
    assert url_response.get_json()['data']['url'] == 'json://example.test/coinx'

    update_response = client.patch(f"/api/notification-channels/{channel['id']}", json={
        'name': 'ops', 'url': 'json://example.test/updated', 'enabled': True,
    })
    assert update_response.status_code == 200
    assert 'example.test' not in update_response.get_data(as_text=True)
    stored_channel = db_session.get(NotificationChannel, channel['id'])
    assert notifications.decrypt_apprise_url(stored_channel) == 'json://example.test/updated'
    updated_url_response = client.get(f"/api/notification-channels/{channel['id']}/url")
    assert updated_url_response.get_json()['data']['url'] == 'json://example.test/updated'

    rule_response = client.post('/api/alert-rules', json={
        'name': 'all funding',
        'event_type': notifications.EVENT_FUNDING_RATE,
        'scope_type': 'all_market',
        'scope': {},
        'params': {'threshold': 0.001, 'direction': 'absolute'},
        'channel_ids': [channel['id']],
        'enabled': False,
    })
    assert rule_response.status_code == 201
    rule = rule_response.get_json()['data']
    assert rule['channel_ids'] == [channel['id']]
    assert rule['params']['recovery_confirmations'] == 3
    assert db_session.query(AlertRuleChannel).filter_by(rule_id=rule['id'], channel_id=channel['id']).one()

    db_session.add(NotificationDelivery(
        rule_id=rule['id'], channel_id=channel['id'], event_key='rule:test',
        event_status='summary', delivery_status='success', sent_at=123,
        payload_json={'message': {'title': '资金费率异常', 'body': 'BTCUSDT 资金费率 1.00%\n\n时间：2026-07-23 18:00:00'}},
    ))
    db_session.commit()
    deliveries_response = client.get(f"/api/alert-rules/{rule['id']}/deliveries")
    delivery = deliveries_response.get_json()['data']['items'][0]
    assert delivery['message']['title'] == '资金费率异常'
    assert 'BTCUSDT' in delivery['message']['body']


def test_channel_test_api_returns_delivery_error(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    channel = create_channel(db_session)

    def fail_delivery(*_args, **_kwargs):
        raise RuntimeError('Telegram request timed out')

    monkeypatch.setattr(notifications, 'send_apprise', fail_delivery)
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)

    response = app.test_client().post(f'/api/notification-channels/{channel.id}/test')

    assert response.status_code == 502
    payload = response.get_json()
    assert payload['message'] == '测试发送失败：Telegram request timed out'
    assert payload['data']['error_message'] == 'Telegram request timed out'


def test_channel_test_api_accepts_custom_telegram_html(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    monkeypatch.setattr(notifications, 'apprise_target_type', lambda _: 'Telegram')
    channel = create_channel(db_session)
    sent = []
    monkeypatch.setattr(notifications, 'send_apprise', lambda *args, **kwargs: sent.append((args, kwargs)))
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)

    response = app.test_client().post(
        f'/api/notification-channels/{channel.id}/test',
        json={
            'title': '链路测试',
            'body': '<a href="bnc://app.binance.com/markets/marketsDetail?at=futures&amp;symbol=BTCUSDT">BTC</a>',
            'body_format': 'html',
        },
    )

    assert response.status_code == 200
    assert sent[0][1] == {'body_format': 'html'}
    assert sent[0][0][2] == '<a href="bnc://app.binance.com/markets/marketsDetail?at=futures&amp;symbol=BTCUSDT">BTC</a>'
    delivery = db_session.query(NotificationDelivery).one()
    assert delivery.payload_json['message']['title'] == '链路测试'
    assert delivery.payload_json['message']['body_html'] == sent[0][0][2]
    assert db_session.query(AlertState).count() == 0


def test_channel_test_api_rejects_html_for_non_telegram(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    monkeypatch.setattr(notifications, 'apprise_target_type', lambda _: 'Bark')
    channel = create_channel(db_session)
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)

    response = app.test_client().post(
        f'/api/notification-channels/{channel.id}/test',
        json={'body': '<b>BTC</b>', 'body_format': 'html'},
    )

    assert response.status_code == 400
    assert response.get_json()['message'] == 'HTML test messages require a Telegram channel'
    assert db_session.query(NotificationDelivery).count() == 0


def test_delivery_retries_immediately_before_recording_success(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr(config, 'NOTIFICATION_RETRY_IMMEDIATE_ATTEMPTS', 3)
    monkeypatch.setattr(config, 'NOTIFICATION_RETRY_MAX_ATTEMPTS', 5)
    monkeypatch.setattr(notifications.time, 'sleep', lambda *_args: None)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    attempts = []

    def send(*_args, **_kwargs):
        attempts.append(True)
        if len(attempts) < 3:
            raise RuntimeError('Telegram request timed out')

    monkeypatch.setattr(notifications, 'send_apprise', send)

    delivery = notifications._delivery(
        db_session, rule, channel, 'rule:test|subject:BTCUSDT',
        'triggered', {'event_type': rule.event_type}, '测试', 'BTCUSDT',
    )

    assert delivery.delivery_status == 'success'
    assert delivery.attempt_count == 3
    assert delivery.retryable is False
    assert delivery.next_retry_at is None
    assert len(attempts) == 3


def test_delivery_retry_can_be_disabled(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr(config, 'NOTIFICATION_RETRY_ENABLED', False)
    monkeypatch.setattr(config, 'NOTIFICATION_RETRY_IMMEDIATE_ATTEMPTS', 3)
    channel = create_channel(db_session)
    attempts = []

    def send(*_args, **_kwargs):
        attempts.append(True)
        raise RuntimeError('Telegram request timed out')

    monkeypatch.setattr(notifications, 'send_apprise', send)

    delivery = notifications._delivery(
        db_session, None, channel, 'channel:test|disabled',
        'test', {}, '测试', '失败',
    )

    assert delivery.delivery_status == 'failed'
    assert delivery.attempt_count == 1
    assert delivery.retryable is False
    assert delivery.next_retry_at is None
    assert len(attempts) == 1


def test_retry_failed_delivery_marks_state_notified_after_success(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    state = AlertState(
        rule_id=rule.id, subject_key='BTCUSDT', dimension_key='absolute',
        state='triggered', consecutive_matches=1,
    )
    db_session.add(state)
    db_session.flush()
    db_session.add(NotificationDelivery(
        rule_id=rule.id, channel_id=channel.id, event_key='rule:test|subject:BTCUSDT',
        event_status='triggered', payload_json={
            'message': {'title': '测试', 'body': 'BTCUSDT'},
            '_delivery_context': {'state_ids': [state.id]},
        },
        delivery_status='failed', attempt_count=3, retryable=True,
        next_retry_at=100, error_message='timeout', sent_at=99,
    ))
    db_session.commit()

    result = notifications.retry_failed_notification_deliveries(
        session=db_session, now=100, limit=10,
    )

    assert result == {'status': 'success', 'retried': 1, 'sent': 1, 'failed': 0}
    delivery = db_session.query(NotificationDelivery).one()
    assert delivery.delivery_status == 'success'
    assert delivery.attempt_count == 4
    assert delivery.retryable is False
    assert delivery.next_retry_at is None
    db_session.refresh(state)
    assert state.last_notified_at == 100


def test_retry_failed_delivery_stops_at_max_attempts(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr(config, 'NOTIFICATION_RETRY_MAX_ATTEMPTS', 5)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    db_session.add(NotificationDelivery(
        rule_id=rule.id, channel_id=channel.id, event_key='rule:test|max',
        event_status='triggered', payload_json={
            'message': {'title': '测试', 'body': 'BTCUSDT'},
        },
        delivery_status='failed', attempt_count=4, retryable=True,
        next_retry_at=100, sent_at=99,
    ))
    db_session.commit()
    monkeypatch.setattr(
        notifications, 'send_apprise',
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError('timeout')),
    )

    result = notifications.retry_failed_notification_deliveries(
        session=db_session, now=100, limit=10,
    )

    assert result == {'status': 'success', 'retried': 1, 'sent': 0, 'failed': 1}
    delivery = db_session.query(NotificationDelivery).one()
    assert delivery.attempt_count == 5
    assert delivery.delivery_status == 'failed'
    assert delivery.retryable is False
    assert delivery.next_retry_at is None


def test_retry_failed_delivery_ignores_failures_older_than_max_age(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr(config, 'NOTIFICATION_RETRY_MAX_AGE_SECONDS', 60)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    db_session.add(NotificationDelivery(
        rule_id=rule.id, channel_id=channel.id, event_key='rule:test|old',
        event_status='triggered', payload_json={
            'message': {'title': '测试', 'body': 'BTCUSDT'},
        },
        delivery_status='failed', attempt_count=3, retryable=True,
        next_retry_at=2_000_000, sent_at=1_000_000,
        first_failed_at=1_000_000,
    ))
    db_session.commit()
    monkeypatch.setattr(
        notifications, 'send_apprise',
        lambda *_args, **_kwargs: pytest.fail('old delivery must not be retried'),
    )

    result = notifications.retry_failed_notification_deliveries(
        session=db_session, now=2_000_000, limit=10,
    )

    assert result == {'status': 'success', 'retried': 0, 'sent': 0, 'failed': 0}
    delivery = db_session.query(NotificationDelivery).one()
    assert delivery.delivery_status == 'failed'
    assert delivery.retryable is True


def test_rule_parameter_change_resets_states_without_recovery(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    if not hasattr(werkzeug, '__version__'):
        werkzeug.__version__ = '3'
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_PRICE_VOLUME, 'market_rank_top',
        {'period': '5m', 'price_change_threshold': 0.01, 'volume_ratio_threshold': 2, 'direction': 'absolute'},
        {'rank_type': 'quote_volume', 'limit': 100},
    )
    db_session.add(AlertState(
        rule_id=rule.id, subject_key='BTCUSDT', dimension_key='absolute',
        state='triggered', consecutive_matches=1,
    ))
    db_session.commit()
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)

    response = app.test_client().patch(f'/api/alert-rules/{rule.id}', json={
        'params': {'period': '5m', 'price_change_threshold': 0.05, 'volume_ratio_threshold': 2, 'direction': 'absolute'},
    })

    assert response.status_code == 200
    assert response.get_json()['meta']['state_reset'] is True
    assert db_session.query(AlertState).filter_by(rule_id=rule.id).count() == 0
    assert db_session.query(NotificationDelivery).filter_by(rule_id=rule.id).count() == 0


def test_manual_evaluation_creates_a_visible_run_record(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    if not hasattr(werkzeug, '__version__'):
        werkzeug.__version__ = '3'
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    rule_id = rule.id
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)
    client = app.test_client()

    response = client.post(f'/api/alert-rules/{rule_id}/evaluate')

    assert response.status_code == 200
    assert response.get_json()['data']['checked'] == 0
    runs_response = client.get('/api/alert-evaluation-runs')
    run = runs_response.get_json()['data'][0]
    assert run['rule_id'] == rule_id
    assert run['status'] == 'success'
    assert run['checked_count'] == 0
    assert run['completed_at'] is not None
    assert run['duration_ms'] is not None
    logs_response = client.get(f"/api/alert-evaluation-runs/{run['id']}/logs")
    logs = logs_response.get_json()['data']['logs']
    assert logs == sorted(logs, key=lambda item: item['timestamp'], reverse=True)
    assert 'evaluation completed' in logs[0]['message']
    assert any(item['message'].startswith('manual evaluation started') for item in logs)
    assert any(item['message'].startswith('evaluation timing: total=') for item in logs)
    metric = db_session.query(AlertEvaluationMetric).filter_by(run_id=run['id']).one()
    assert metric.metrics_json['duration_ms'] >= 0

    rule_runs_response = client.get(f'/api/alert-rules/{rule_id}/evaluation-runs')
    assert rule_runs_response.get_json()['data']['items'][0]['rule_id'] == rule_id


def test_scheduled_evaluation_creates_a_visible_run_record(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr(notifications, 'get_session', lambda: db_session)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    rule_id = rule.id

    result = notifications.evaluate_scheduled_rules(notifications.EVENT_FUNDING_RATE)

    assert result['status'] == 'success'
    run = db_session.query(AlertEvaluationRun).filter_by(rule_id=rule_id).one()
    assert run.trigger_source == 'scheduled'
    assert run.status == 'success'
    assert run.completed_at is not None
    metric = db_session.query(AlertEvaluationMetric).filter_by(run_id=run.id).one()
    assert metric.metrics_json['duration_ms'] >= 0


def test_stale_scheduled_evaluation_is_finalized(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    run = AlertEvaluationRun(
        rule_id=rule.id,
        trigger_source='scheduled',
        status='running',
        started_at=notifications.now_ms() - 5 * 60 * 1000 - 1,
    )
    db_session.add(run)
    db_session.commit()
    if not hasattr(werkzeug, '__version__'):
        werkzeug.__version__ = '3'
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)

    response = app.test_client().get(f'/api/alert-rules/{rule.id}/evaluation-runs')

    assert response.status_code == 200
    item = response.get_json()['data']['items'][0]
    assert item['status'] == 'error'
    assert '5-minute timeout' in item['error_message']
    assert item['completed_at'] is not None


def test_stale_run_with_metrics_is_recovered_as_completed(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    run = AlertEvaluationRun(
        rule_id=rule.id,
        trigger_source='scheduled',
        status='error',
        started_at=notifications.now_ms() - 5 * 60 * 1000 - 1,
        error_message='evaluation exceeded the 5-minute timeout or was interrupted by a service restart',
    )
    db_session.add(run)
    db_session.flush()
    db_session.add(AlertEvaluationMetric(run_id=run.id, metrics_json={'duration_ms': 38}))
    db_session.commit()
    if not hasattr(werkzeug, '__version__'):
        werkzeug.__version__ = '3'
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)

    response = app.test_client().get(f'/api/alert-rules/{rule.id}/evaluation-runs')

    assert response.status_code == 200
    item = response.get_json()['data']['items'][0]
    assert item['status'] == 'success'
    assert item['completed_at'] is not None


def test_rule_state_details_default_to_all_states(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    monkeypatch.setattr('coinx.web.routes.api_notifications.get_session', lambda: db_session)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    db_session.add_all([
        AlertState(rule_id=rule.id, subject_key='BTCUSDT', dimension_key='absolute', state='normal'),
        AlertState(rule_id=rule.id, subject_key='ETHUSDT', dimension_key='absolute', state='triggered'),
    ])
    db_session.commit()
    app = Flask(__name__)
    app.register_blueprint(api_notifications_bp)
    client = app.test_client()

    all_states = client.get(f'/api/alert-rules/{rule.id}/states?limit=5').get_json()['data']
    triggered_states = client.get(f'/api/alert-rules/{rule.id}/states?limit=5&status=triggered').get_json()['data']

    assert all_states['total'] == 2
    assert {item['state'] for item in all_states['items']} == {'normal', 'triggered'}
    assert triggered_states['total'] == 1
    assert triggered_states['items'][0]['subject_key'] == 'ETHUSDT'


def test_evaluation_is_skipped_when_rule_lease_is_held(db_session, monkeypatch):
    configure_notifications(monkeypatch)
    channel = create_channel(db_session)
    rule = create_rule(
        db_session, channel, notifications.EVENT_FUNDING_RATE, 'all_market',
        {'threshold': 0.001, 'direction': 'absolute'},
    )
    monkeypatch.setattr(notifications, 'acquire_evaluation_run_lease', lambda *_args: (True, None))
    monkeypatch.setattr(notifications, '_acquire_evaluation_lease', lambda *_args: (False, None))

    result = notifications.evaluate_rule_with_run(rule, 'scheduled', session=db_session)

    assert result['status'] == 'skipped'
    run = db_session.query(AlertEvaluationRun).filter_by(rule_id=rule.id).one()
    assert run.status == 'skipped'
    assert run.completed_at is not None


def test_notification_management_page_renders():
    if not hasattr(werkzeug, '__version__'):
        werkzeug.__version__ = '3'
    app = Flask(__name__, template_folder='../src/coinx/web/templates')
    app.register_blueprint(pages_bp)

    response = app.test_client().get('/notification-management')

    body = response.get_data(as_text=True)
    assert response.status_code == 200
    assert '告警管理' in body
    assert 'market.trade_opportunity.actionable' in body
    assert '最小止损 %' in body
    assert 'max_stop_loss_percent' in body
    assert '恢复通知' in body
    assert 'recoveryEnabled' in body
    assert 'recovery_enabled:form.recoveryEnabled' in body
    assert '编辑通知渠道' in body
    assert '更新 URL' not in body
    assert 'matchAppriseTemplate' in body
    assert '发送测试消息' in body
    assert 'openTestModal' in body
    assert 'body_format' in body
    assert 'showTestModal = false' in body
    assert 'const loadChannels' in body
    assert 'Promise.allSettled' in body
