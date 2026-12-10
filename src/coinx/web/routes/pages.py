from flask import Blueprint, redirect, render_template, url_for

from coinx import config
from coinx.config import TIME_INTERVALS
from coinx.utils import logger


pages_bp = Blueprint('pages', __name__)


@pages_bp.route('/')
def index():
    logger.info("访问多周期矩阵页面")
    return render_template('index.html', time_intervals=TIME_INTERVALS)


@pages_bp.route('/pwa-start')
def pwa_start():
    return render_template('pwa_start.html')


@pages_bp.route('/new-home')
def new_home():
    logger.info("访问多周期矩阵兼容入口，重定向到默认首页")
    return redirect(url_for('pages.index'))


@pages_bp.route('/legacy-home')
def legacy_home():
    logger.info("访问旧首页")
    return render_template('legacy_home.html', time_intervals=TIME_INTERVALS)


@pages_bp.route('/coins-config')
def coins_config():
    """币种配置页面"""
    logger.info("访问币种配置页面")
    return render_template('coins_config.html')


@pages_bp.route('/coin-detail')
def coin_detail():
    """币种详情页面"""
    logger.info("访问币种详情页面")
    return render_template('coin_detail.html', time_intervals=TIME_INTERVALS)


@pages_bp.route('/market-rank')
def market_rank():
    """行情榜页面"""
    logger.info("访问行情榜页面")
    return render_template('market_rank.html')


@pages_bp.route('/open-interest')
def open_interest():
    """跨交易所持仓量与流通量页面。"""
    logger.info("访问持仓量概览页面")
    return render_template('open_interest.html')


@pages_bp.route('/global-assets')
def global_assets():
    """CoinGlass global-assets snapshot page."""
    logger.info('访问 CoinGlass 全球资产页面')
    return render_template(
        'global_assets.html',
        global_assets_defaults={
            'page_size': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_PAGE_SIZE,
            'sort_by': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_SORT_BY,
            'sort_order': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_SORT_ORDER,
            'min_market_cap': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_MARKET_CAP,
            'min_oi_market_cap_ratio': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_OI_MARKET_CAP_RATIO,
            'min_h1_oi_change': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H1_OI_CHANGE,
            'min_h4_oi_change': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H4_OI_CHANGE,
            'min_h24_oi_change': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_H24_OI_CHANGE,
            'min_account_long_short_ratio': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_ACCOUNT_LONG_SHORT_RATIO,
            'min_top_account_long_short_ratio': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_TOP_ACCOUNT_LONG_SHORT_RATIO,
            'min_top_position_long_short_ratio': config.COINGLASS_GLOBAL_ASSETS_DEFAULT_MIN_TOP_POSITION_LONG_SHORT_RATIO,
        },
    )


@pages_bp.route('/hedge-calculator')
def hedge_calculator():
    """对冲计算器页面"""
    logger.info("访问对冲计算器页面")
    return render_template('hedge_calculator.html')


@pages_bp.route('/market-structure-score')
def market_structure_score():
    """合约市场结构评分页面"""
    logger.info("访问合约市场结构评分页面")
    return render_template('market_structure_score.html')


@pages_bp.route('/trade-opportunities')
def trade_opportunities():
    """交易机会扫描页面。"""
    return render_template('trade_opportunities.html')


@pages_bp.route('/smart-money')
def smart_money():
    """Binance Futures Smart Money 30m snapshot page."""
    logger.info('访问合约聪明钱页面')
    return render_template('smart_money.html')


@pages_bp.route('/funding-rate')
def funding_rate():
    """资金费率页面"""
    logger.info("访问资金费率页面")
    return render_template('funding_rate.html')


@pages_bp.route('/task-jobs')
def task_jobs():
    """任务管理页面"""
    logger.info("访问任务管理页面")
    return render_template('task_jobs.html')


@pages_bp.route('/database-stats')
def database_stats():
    """数据库存储统计页面"""
    logger.info("访问数据库存储统计页面")
    return render_template('database_stats.html')


@pages_bp.route('/notification-management')
def notification_management():
    """告警与通知管理页面。"""
    logger.info('访问告警管理页面')
    return render_template('notification_management.html')


@pages_bp.route('/rss')
def rss_management():
    """RSS subscription management and article reader."""
    logger.info('访问 RSS 订阅管理页面')
    return render_template('rss_management.html')
