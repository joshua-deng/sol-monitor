# -*- coding: utf-8 -*-
"""
K线拐点净流入监控系统 - 主入口
===================================
功能:
1. WebSocket接收实时交易 + 新币创建事件
2. 30秒滑动窗口计算净流入/市值 → 预警触发
3. 预警后确认: 用户画像(第三层) + MACD/布林带检测
4. 多组参数对照（A/B测试不同阈值）
5. 信号质量统计（每组独立统计）
6. Web界面动态调参 + 统计展示
"""

import asyncio
import json
import time
import logging
import os
import csv
import threading
import copy
from datetime import datetime
from collections import deque

from flask import Flask, render_template_string, jsonify, request

from db_manager import DBManager
from trade_ingestor import TradeIngestor
from sliding_window import SlidingWindowEngine
from user_profiler import UserProfiler
from macd_confirmer import MACDConfirmer

# ============================================
# 日志配置
# ============================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(name)s] %(levelname)s: %(message)s'
)
logger = logging.getLogger('monitor')

# ============================================
# 对照组参数类
# ============================================
class ParamGroup:
    """一组参数配置 + 该组的信号记录和统计"""

    def __init__(self, group_id, name, params):
        self.group_id = group_id
        self.name = name                    # 显示名称，如 "基线5%", "激进3%"
        self.enabled = True

        # 阈值参数
        self.net_inflow_mcap_pct = params.get('net_inflow_mcap_pct', 5.0)   # 净流入/市值 %
        self.min_trade_count = params.get('min_trade_count', 5)              # 最少交易笔数
        self.min_buy_user_count = params.get('min_buy_user_count', 0)       # 最少买入人数
        self.min_buy_no_sell_count = params.get('min_buy_no_sell_count', 0)  # 最少买入未卖出人数
        self.require_macd = params.get('require_macd', False)               # 是否要求MACD确认
        self.require_low_freq = params.get('require_low_freq', True)       # 是否要求存在低频用户（默认开启）
        self.cooldown_seconds = params.get('cooldown_seconds', 1800)        # 冷却秒数（默认30分钟）

        # 该组的信号记录
        self.alerts = deque(maxlen=200)
        self.alert_count = 0

        # 该组的冷却记录 {mint: last_alert_time}
        self._cooldown_map = {}

    def check_cooldown(self, mint):
        """检查该组对某代币是否在冷却中"""
        if not self.cooldown_seconds:  # None 或 0 都表示不冷却
            return False
        last = self._cooldown_map.get(mint, 0)
        in_cooldown = (time.time() - last) < self.cooldown_seconds
        if in_cooldown and last > 0:
            remaining = self.cooldown_seconds - (time.time() - last)
            logger.debug(f"[CD] {self.name}: {mint[:12]} 冷却中 剩余{remaining:.0f}s")
        return in_cooldown

    def record_cooldown(self, mint):
        """记录冷却"""
        self._cooldown_map[mint] = time.time()

    def matches(self, layer1, layer2=None, macd_result=None, low_freq_result=None):
        """检查layer1指标是否满足该组阈值"""
        if layer1['net_inflow_mcap_ratio'] < self.net_inflow_mcap_pct:
            return False
        if layer1['trade_count_in_window'] < self.min_trade_count:
            return False
        if layer1['buy_user_count'] < self.min_buy_user_count:
            return False
        if self.min_buy_no_sell_count > 0 and layer2:
            if layer2.get('buy_no_sell_count', 0) < self.min_buy_no_sell_count:
                return False
        if self.require_macd and macd_result:
            if not macd_result.get('confirmed', False):
                return False
        if self.require_low_freq and low_freq_result:
            if low_freq_result.get('low_freq_count', 0) < 1:
                return False
        return True

    def to_dict(self):
        """序列化为dict（给前端用）"""
        return {
            'group_id': self.group_id,
            'name': self.name,
            'enabled': self.enabled,
            'params': {
                'net_inflow_mcap_pct': self.net_inflow_mcap_pct,
                'min_trade_count': self.min_trade_count,
                'min_buy_user_count': self.min_buy_user_count,
                'min_buy_no_sell_count': self.min_buy_no_sell_count,
                'require_macd': self.require_macd,
                'require_low_freq': self.require_low_freq,
                'cooldown_seconds': self.cooldown_seconds,
            },
            'stats': {
                'alert_count': self.alert_count,
            },
        }


# ============================================
# 全局状态
# ============================================
class MonitorState:
    def __init__(self):
        self.stats = {
            'total_trades': 0,
            'total_alerts': 0,
            'total_confirmed': 0,
            'active_tokens': 0,
            'new_tokens': 0,
            'uptime_start': time.time(),
        }
        self.status = 'initializing'
        self.last_update = None

        # 新币列表（最近100个）
        self.recent_new_tokens = deque(maxlen=100)

        # 对照组列表
        self.param_groups = []
        self._next_group_id = 1

    def add_group(self, name, params):
        """添加一个对照组"""
        gid = self._next_group_id
        self._next_group_id += 1
        group = ParamGroup(gid, name, params)
        self.param_groups.append(group)
        return group

    def get_group(self, group_id):
        """获取对照组"""
        for g in self.param_groups:
            if g.group_id == group_id:
                return g
        return None

    def remove_group(self, group_id):
        """删除对照组"""
        self.param_groups = [g for g in self.param_groups if g.group_id != group_id]


state = MonitorState()

# 初始化默认对照组
state.add_group("基线 5%", {
    'net_inflow_mcap_pct': 5.0,
    'min_trade_count': 5,
})
state.add_group("宽松 3%", {
    'net_inflow_mcap_pct': 3.0,
    'min_trade_count': 5,
})
state.add_group("严格 10%", {
    'net_inflow_mcap_pct': 10.0,
    'min_trade_count': 5,
    'min_buy_user_count': 3,
})

# ============================================
# 数据保存目录
# ============================================
DATA_DIR = "monitor_data"
os.makedirs(DATA_DIR, exist_ok=True)


# ============================================
# 预警回调
# ============================================
async def on_alert_check(mint, layer1_metrics, trade):
    """
    预警检查回调 —— 由 TradeIngestor 在每笔交易后调用
    对每个对照组分别检查阈值，分别记录
    """
    global state

    state.stats['total_trades'] = ingestor.trade_count
    state.stats['new_tokens'] = ingestor.new_token_count
    state.stats['active_tokens'] = window_engine.get_active_token_count()
    state.last_update = datetime.now().strftime('%H:%M:%S')

    # 代币安全检查：必须是新币 或 1小时内有交易记录
    # 否则可能是加池子的老币，有撤池子风险，跳过不提醒
    if not ingestor.is_token_safe(mint):
        return

    # 找出所有可能触发的对照组（先用净流入/市值最低门槛过一遍）
    min_threshold = min((g.net_inflow_mcap_pct for g in state.param_groups if g.enabled), default=999)
    if layer1_metrics['net_inflow_mcap_ratio'] < min_threshold:
        return

    # 计算第二层（一次计算，多组共用）
    layer2 = window_engine.compute_layer2(mint)

    # 获取窗口状态（第三层和低频检查共用）
    window_state = window_engine.get_state(mint)

    # 计算第三层
    layer3 = None
    if layer2 and layer2['buy_no_sell_makers']:
        current_buy_amounts = {}
        if window_state:
            for t in window_state.trades:
                if t.is_buy and t.amount_usd >= 50:
                    current_buy_amounts[t.maker] = current_buy_amounts.get(t.maker, 0) + t.amount_usd

        layer3 = user_profiler.analyze_users(
            layer2['buy_no_sell_makers'],
            mint,
            current_buy_amounts
        )

    # 低频用户检查（所有窗口内>50U的maker）
    # 低频用户定义：24h内买次数>1且<5，卖次数>1且<5（真实交易者，非机器人）
    low_freq_result = None
    if window_state:
        all_makers_50u = set()
        for t in window_state.trades:
            if t.amount_usd >= 50:
                all_makers_50u.add(t.maker)
        if all_makers_50u:
            low_freq_result = user_profiler.check_low_freq_users(
                list(all_makers_50u), mint
            )

    # MACD确认
    macd_result = macd_confirmer.check_confirmation(mint)

    # 获取代币名称/符号
    token_info = ingestor.get_token_info(mint)
    symbol = token_info['symbol'] if token_info else ''
    name = token_info['name'] if token_info else ''

    # 组装基础预警数据（各组共用）
    base_alert = {
        'time': datetime.now().strftime('%H:%M:%S'),
        'timestamp': time.time(),
        'mint': mint,
        'symbol': symbol,
        'name': name,
        # 第一层
        'net_inflow': layer1_metrics['net_inflow'],
        'net_inflow_mcap_ratio': layer1_metrics['net_inflow_mcap_ratio'],
        'mcap': layer1_metrics['mcap'],
        'buy_count': layer1_metrics['buy_count'],
        'sell_count': layer1_metrics['sell_count'],
        'buy_user_count': layer1_metrics['buy_user_count'],
        'sell_user_count': layer1_metrics['sell_user_count'],
        'buy_volume': layer1_metrics['buy_volume_usd'],
        'sell_volume': layer1_metrics['sell_volume_usd'],
        'price': layer1_metrics['price'],
        # 第二层
        'buy_no_sell_count': layer2['buy_no_sell_count'] if layer2 else 0,
        'buy_no_sell_amount': layer2['buy_no_sell_amount'] if layer2 else 0,
        'buy_no_sell_ratio': layer2['buy_no_sell_ratio'] if layer2 else 0,
        'repeat_buyer_count': layer2['repeat_buyer_count'] if layer2 else 0,
        'avg_buy_amount': layer2['avg_buy_amount'] if layer2 else 0,
        # 第三层
        'anomaly_count': layer3['anomaly_count'] if layer3 else 0,
        'anomaly_ratio': layer3['anomaly_ratio'] if layer3 else 0,
        'new_user_count': layer3['new_user_count'] if layer3 else 0,
        'new_user_ratio': layer3['new_user_ratio'] if layer3 else 0,
        'high_freq_count': layer3['high_freq_count'] if layer3 else 0,
        'data_source': layer3['data_source'] if layer3 else 'none',
        # MACD
        'macd_confirmed': macd_result.get('confirmed', False),
        'macd_signals': macd_result.get('signals', {}),
        'macd_kline_count': macd_result.get('kline_count', 0),
        # 低频用户
        'low_freq_count': low_freq_result['low_freq_count'] if low_freq_result else 0,
    }

    # 对每个对照组检查
    triggered_any = False
    triggered_groups = []
    for group in state.param_groups:
        if not group.enabled:
            continue
        if group.check_cooldown(mint):
            continue
        if not group.matches(layer1_metrics, layer2, macd_result, low_freq_result):
            continue

        # 该组触发
        group.alert_count += 1
        group.record_cooldown(mint)
        triggered_any = True
        triggered_groups.append(group.name)

        alert = copy.copy(base_alert)
        alert['id'] = group.alert_count
        alert['group_id'] = group.group_id
        alert['group_name'] = group.name
        group.alerts.appendleft(alert)

    if triggered_any:
        state.stats['total_alerts'] += 1

        # 记录到SQLite（全局去重，只记一次）
        db.record_alert(mint, json.dumps({
            'layer1': layer1_metrics,
            'layer2': layer2,
            'layer3': {k: v for k, v in (layer3 or {}).items() if k != 'user_details'} if layer3 else None,
            'macd': macd_result,
        }))

        # 保存到CSV
        save_alert_csv(base_alert)

        # 日志（只显示实际触发的组，不包括被冷却跳过的）
        macd_tag = ' [MACD]' if base_alert['macd_confirmed'] else ''
        sym_tag = f" [{symbol}]" if symbol else ''
        low_freq_tag = f" 低频={base_alert['low_freq_count']}" if base_alert['low_freq_count'] > 0 else ''
        logger.info(
            f"ALERT {mint[:12]}...{sym_tag} "
            f"净流入=${base_alert['net_inflow']:.0f} "
            f"比值={base_alert['net_inflow_mcap_ratio']:.1f}% "
            f"买入人数={base_alert['buy_user_count']} "
            f"未卖出={base_alert['buy_no_sell_count']}"
            f"{low_freq_tag}{macd_tag} "
            f"[组: {', '.join(triggered_groups)}]"
        )


def on_new_token(token_info):
    """新币创建回调"""
    state.recent_new_tokens.appendleft({
        'address': token_info['address'],
        'symbol': token_info['symbol'],
        'name': token_info['name'],
        'platform': token_info['platform'],
        'time': datetime.now().strftime('%H:%M:%S'),
        'create_time': token_info['create_time'],
    })


def save_alert_csv(alert):
    """保存预警到CSV"""
    today = datetime.now().strftime('%Y%m%d')
    filepath = os.path.join(DATA_DIR, f'alerts_{today}.csv')

    file_exists = os.path.exists(filepath)
    fieldnames = [
        'id', 'time', 'timestamp', 'mint', 'symbol', 'name',
        'net_inflow', 'net_inflow_mcap_ratio', 'mcap', 'price',
        'buy_count', 'sell_count', 'buy_user_count', 'sell_user_count',
        'buy_volume', 'sell_volume',
        'buy_no_sell_count', 'buy_no_sell_amount', 'buy_no_sell_ratio',
        'repeat_buyer_count', 'avg_buy_amount',
        'anomaly_count', 'anomaly_ratio', 'new_user_count', 'new_user_ratio',
        'high_freq_count', 'data_source',
        'macd_confirmed', 'macd_kline_count',
        'low_freq_count',
    ]
    with open(filepath, 'a', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        row = {k: v for k, v in alert.items() if k in fieldnames}
        writer.writerow(row)


# ============================================
# Flask Web 界面
# ============================================
app = Flask(__name__)

HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>净流入监控系统</title>
    <meta charset="utf-8">
    <style>
        * { box-sizing: border-box; }
        body { font-family: 'Consolas', 'Courier New', monospace; background: #0a0a0a; color: #e0e0e0; margin: 0; padding: 15px; font-size: 13px; }
        h1 { color: #00ff88; margin: 0 0 15px 0; font-size: 22px; }
        h2 { color: #00cc66; margin: 15px 0 8px 0; font-size: 16px; }
        h3 { color: #aaa; margin: 10px 0 5px 0; font-size: 14px; }

        /* 顶部统计 */
        .stats { display: flex; gap: 12px; margin-bottom: 15px; flex-wrap: wrap; }
        .stat-box { background: #1a1a2e; padding: 10px 18px; border-radius: 6px; border: 1px solid #333; min-width: 100px; }
        .stat-value { font-size: 20px; font-weight: bold; color: #00ff88; }
        .stat-label { font-size: 11px; color: #888; }

        /* 表格 */
        table { border-collapse: collapse; width: 100%; font-size: 11px; }
        th { background: #1a1a2e; color: #00ff88; padding: 6px 8px; text-align: left; position: sticky; top: 0; white-space: nowrap; }
        td { padding: 4px 8px; border-bottom: 1px solid #1a1a1a; white-space: nowrap; }
        tr:hover { background: #1a1a2e; }
        .positive { color: #00ff88; }
        .negative { color: #ff4444; }
        .macd-ok { color: #ffaa00; font-weight: bold; }
        .mint-link { color: #4488ff; text-decoration: none; font-size: 11px; }
        .mint-link:hover { text-decoration: underline; }

        /* 状态 */
        #status { position: fixed; top: 10px; right: 20px; padding: 4px 12px; border-radius: 4px; font-size: 11px; z-index: 100; }
        .status-running { background: #004400; color: #00ff88; }
        .status-init { background: #444400; color: #ffff00; }

        /* 对照组面板 */
        .groups-panel { background: #111; border: 1px solid #333; border-radius: 8px; padding: 12px; margin-bottom: 15px; }
        .group-card { display: inline-block; background: #1a1a2e; border: 1px solid #444; border-radius: 6px; padding: 10px; margin: 4px; min-width: 220px; vertical-align: top; }
        .group-card.disabled { opacity: 0.5; }
        .group-name { font-weight: bold; color: #00ff88; font-size: 14px; }
        .group-param { color: #aaa; font-size: 11px; margin: 2px 0; }
        .group-stat { color: #ffaa00; font-size: 13px; font-weight: bold; }
        .group-actions { margin-top: 6px; }
        .group-actions button { font-size: 11px; padding: 2px 8px; margin-right: 4px; cursor: pointer; border-radius: 3px; border: 1px solid #555; }
        .btn-toggle { background: #333; color: #fff; }
        .btn-edit { background: #1a1a3e; color: #4488ff; }
        .btn-save { background: #004400; color: #00ff88; }
        .group-edit-row { margin: 3px 0; }
        .group-edit-row label { display: inline-block; width: 110px; color: #888; font-size: 11px; }
        .group-edit-row input { background: #0a0a0a; color: #fff; border: 1px solid #555; border-radius: 3px; padding: 2px 5px; width: 70px; font-size: 11px; }
        .group-edit-row input[type="checkbox"] { width: auto; }
        .btn-delete { background: #440000; color: #ff6666; }
        .btn-primary { background: #004400; color: #00ff88; border: 1px solid #00ff88; }

        /* 添加对照组表单 */
        .add-group-form { background: #1a1a2e; border: 1px solid #444; border-radius: 6px; padding: 10px; margin-top: 8px; display: none; }
        .add-group-form label { display: inline-block; width: 130px; color: #aaa; font-size: 11px; }
        .add-group-form input { background: #0a0a0a; color: #fff; border: 1px solid #555; border-radius: 3px; padding: 3px 6px; width: 80px; font-size: 11px; }
        .add-group-form .form-row { margin: 3px 0; }

        /* 信号质量统计 */
        .quality-panel { background: #111; border: 1px solid #333; border-radius: 8px; padding: 12px; margin-bottom: 15px; }
        .quality-table { width: auto; }
        .quality-table th { padding: 4px 12px; font-size: 12px; }
        .quality-table td { padding: 4px 12px; font-size: 12px; }

        /* Tab切换 */
        .tab-bar { display: flex; gap: 0; margin-bottom: 10px; }
        .tab-btn { padding: 6px 16px; border: 1px solid #444; border-bottom: none; background: #111; color: #888; cursor: pointer; border-radius: 6px 6px 0 0; font-size: 12px; }
        .tab-btn.active { background: #1a1a2e; color: #00ff88; border-color: #00ff88; }
        .tab-content { display: none; }
        .tab-content.active { display: block; }

        /* 新币列表 */
        .new-token-item { display: inline-block; background: #1a1a1a; border: 1px solid #333; border-radius: 4px; padding: 3px 8px; margin: 2px; font-size: 11px; }
        .new-token-item .symbol { color: #ffaa00; font-weight: bold; }
        .new-token-item .time { color: #666; }
    </style>
</head>
<body>
    <h1>净流入监控系统</h1>
    <div id="status" class="status-init">初始化中...</div>

    <!-- 顶部统计 -->
    <div class="stats">
        <div class="stat-box">
            <div class="stat-value" id="total-trades">0</div>
            <div class="stat-label">总交易数</div>
        </div>
        <div class="stat-box">
            <div class="stat-value" id="total-alerts">0</div>
            <div class="stat-label">总预警数</div>
        </div>
        <div class="stat-box">
            <div class="stat-value" id="active-tokens">0</div>
            <div class="stat-label">活跃代币</div>
        </div>
        <div class="stat-box">
            <div class="stat-value" id="new-tokens">0</div>
            <div class="stat-label">新币数</div>
        </div>
        <div class="stat-box">
            <div class="stat-value" id="last-update">-</div>
            <div class="stat-label">最后更新</div>
        </div>
        <div class="stat-box">
            <div class="stat-value" id="platform-info" style="font-size:11px;color:#aaa;">-</div>
            <div class="stat-label">平台分布</div>
        </div>
        <div class="stat-box">
            <div class="stat-value" style="font-size:13px;">
                <input type="number" id="global-cooldown" value="1800" style="width:60px; background:#0a0a0a; color:#00ff88; border:1px solid #555; border-radius:3px; padding:2px 4px; font-size:13px; text-align:center;" onchange="setGlobalCooldown()">
                <span style="font-size:11px;color:#aaa;">秒</span>
            </div>
            <div class="stat-label">全局冷却时间 <span id="cooldown-hint" style="color:#666;"></span></div>
        </div>
    </div>

    <!-- Tab切换 -->
    <div class="tab-bar">
        <div class="tab-btn active" onclick="switchTab('alerts')">预警信号</div>
        <div class="tab-btn" onclick="switchTab('groups')">对照组管理</div>
        <div class="tab-btn" onclick="switchTab('quality')">信号质量统计</div>
        <div class="tab-btn" onclick="switchTab('newtokens')">新币列表</div>
    </div>

    <!-- ===== Tab 1: 预警信号 ===== -->
    <div id="tab-alerts" class="tab-content active">
        <div style="margin-bottom: 8px;">
            <label style="color:#aaa; font-size:11px;">选择对照组: </label>
            <select id="group-filter" onchange="updateAlerts()" style="background:#1a1a2e; color:#fff; border:1px solid #555; border-radius:3px; padding:2px 6px; font-size:11px;">
                <option value="all">全部</option>
            </select>
        </div>
        <table>
            <thead>
                <tr>
                    <th>#</th>
                    <th>时间</th>
                    <th>对照组</th>
                    <th>代币</th>
                    <th>净流入$</th>
                    <th>净流入/市值</th>
                    <th>市值$</th>
                    <th>买/卖人数</th>
                    <th>买/卖次数</th>
                    <th>未卖出</th>
                    <th>复购</th>
                    <th>异常用户</th>
                    <th>新用户</th>
                    <th>低频</th>
                    <th>MACD</th>
                </tr>
            </thead>
            <tbody id="alerts-body">
            </tbody>
        </table>
    </div>

    <!-- ===== Tab 2: 对照组管理 ===== -->
    <div id="tab-groups" class="tab-content">
        <div class="groups-panel">
            <h3>当前对照组 <button class="btn-primary" onclick="toggleAddForm()">+ 添加对照组</button></h3>
            <div id="groups-container"></div>

            <div class="add-group-form" id="add-group-form">
                <h3>添加新对照组</h3>
                <div class="form-row">
                    <label>组名:</label>
                    <input type="text" id="new-group-name" value="新对照组" style="width:150px;">
                </div>
                <div class="form-row">
                    <label>净流入/市值 >=</label>
                    <input type="number" id="new-net-pct" value="5.0" step="0.5"> %
                </div>
                <div class="form-row">
                    <label>最少交易笔数 >=</label>
                    <input type="number" id="new-min-trades" value="5" step="1">
                </div>
                <div class="form-row">
                    <label>最少买入人数 >=</label>
                    <input type="number" id="new-min-buyers" value="0" step="1">
                </div>
                <div class="form-row">
                    <label>最少未卖出人数 >=</label>
                    <input type="number" id="new-min-bns" value="0" step="1">
                </div>
                <div class="form-row">
                    <label>要求MACD确认:</label>
                    <input type="checkbox" id="new-require-macd">
                </div>
                <div class="form-row">
                    <label>要求低频用户:</label>
                    <input type="checkbox" id="new-require-lowfreq" checked>
                </div>
                <div class="form-row">
                    <label>冷却时间(秒):</label>
                    <input type="number" id="new-cooldown" value="1800" placeholder="0=不限，默认1800(30分钟)">
                </div>
                <div class="form-row" style="margin-top:8px;">
                    <button class="btn-primary" onclick="addGroup()">确认添加</button>
                    <button class="btn-toggle" onclick="toggleAddForm()">取消</button>
                </div>
            </div>
        </div>
    </div>

    <!-- ===== Tab 3: 信号质量统计 ===== -->
    <div id="tab-quality" class="tab-content">
        <div class="quality-panel">
            <h3>各对照组信号质量对比</h3>
            <p style="color:#666; font-size:11px;">统计各组在不同净流入/市值区间的信号分布，帮助选择最优阈值</p>
            <table class="quality-table" id="quality-table">
                <thead><tr><th>对照组</th><th>总信号数</th><th>MACD确认数</th><th>MACD确认率</th><th>平均净流入$</th><th>平均净流入/市值</th><th>平均买入人数</th><th>平均未卖出</th><th>有异常用户%</th></tr></thead>
                <tbody id="quality-body"></tbody>
            </table>

            <h3 style="margin-top:15px;">净流入/市值分布（所有信号）</h3>
            <table class="quality-table" id="distribution-table">
                <thead><tr><th>区间</th><th>信号数</th><th>MACD确认数</th><th>MACD确认率</th><th>占比</th></tr></thead>
                <tbody id="distribution-body"></tbody>
            </table>
        </div>
    </div>

    <!-- ===== Tab 4: 新币列表 ===== -->
    <div id="tab-newtokens" class="tab-content">
        <h3>最近创建的新币 (pump平台)</h3>
        <div id="new-tokens-container" style="max-height:500px; overflow-y:auto;"></div>
    </div>

    <script>
    // ============ 工具函数 ============
    function formatMoney(n) {
        if (n === undefined || n === null) return '0';
        if (Math.abs(n) >= 1000000) return (n/1000000).toFixed(1) + 'M';
        if (Math.abs(n) >= 1000) return (n/1000).toFixed(1) + 'K';
        return n.toFixed(0);
    }
    function formatCooldown(seconds) {
        if (!seconds) return '无限制';
        if (seconds >= 3600) return (seconds/3600).toFixed(1) + '小时';
        if (seconds >= 60) return Math.round(seconds/60) + '分钟';
        return seconds + '秒';
    }

    // ============ Tab切换 ============
    function switchTab(name) {
        document.querySelectorAll('.tab-btn').forEach(function(el, i) {
            var tabs = ['alerts','groups','quality','newtokens'];
            if (tabs[i] === name) { el.classList.add('active'); }
            else { el.classList.remove('active'); }
        });
        document.querySelectorAll('.tab-content').forEach(function(el) { el.classList.remove('active'); });
        document.getElementById('tab-' + name).classList.add('active');
    }

    // ============ 全局数据缓存 ============
    var cachedData = null;

    // ============ 主刷新 ============
    function updateData() {
        fetch('/api/state')
            .then(function(r) { return r.json(); })
            .then(function(data) {
                cachedData = data;
                document.getElementById('total-trades').textContent = data.stats.total_trades.toLocaleString();
                document.getElementById('total-alerts').textContent = data.stats.total_alerts;
                document.getElementById('active-tokens').textContent = data.stats.active_tokens;
                document.getElementById('new-tokens').textContent = data.stats.new_tokens || 0;
                document.getElementById('last-update').textContent = data.last_update || '-';

                var statusEl = document.getElementById('status');
                statusEl.textContent = data.status;
                statusEl.className = data.status === 'running' ? 'status-running' : 'status-init';

                // 平台分布
                var pfInfo = data.platform_counts || {};
                var pfStr = Object.entries(pfInfo).map(function(e) { return e[0] + ':' + e[1]; }).join(' | ');
                document.getElementById('platform-info').textContent = pfStr || '-';

                // 全局冷却（从第一个组读取，初始化时同步）
                if (data.groups && data.groups.length > 0) {
                    var cd = data.groups[0].params.cooldown_seconds || 0;
                    var cdInput = document.getElementById('global-cooldown');
                    if (document.activeElement !== cdInput) {  // 用户没在编辑时才更新
                        cdInput.value = cd;
                    }
                    document.getElementById('cooldown-hint').textContent = '(' + formatCooldown(cd) + ')';
                }

                updateGroupFilter(data.groups);
                updateAlerts();
                if (!editingGroupId) { updateGroupsPanel(data.groups); }
                updateQuality(data.groups, data.quality_distribution);
                updateNewTokens(data.new_tokens);
            })
            .catch(function(e) { console.error('Fetch error:', e); });
    }

    // ============ 预警列表 ============
    function updateGroupFilter(groups) {
        var sel = document.getElementById('group-filter');
        var current = sel.value;
        // 保留第一个"全部"选项
        while (sel.options.length > 1) sel.remove(1);
        groups.forEach(function(g) {
            var opt = document.createElement('option');
            opt.value = g.group_id;
            opt.textContent = g.name + ' (' + g.stats.alert_count + ')';
            sel.appendChild(opt);
        });
        sel.value = current;
    }

    function updateAlerts() {
        if (!cachedData) return;
        var filterId = document.getElementById('group-filter').value;
        var alerts = [];
        cachedData.groups.forEach(function(g) {
            if (filterId !== 'all' && g.group_id != filterId) return;
            (g.alerts || []).forEach(function(a) {
                a._group_name = g.name;
                alerts.push(a);
            });
        });
        // 按时间排序（最新在前）
        alerts.sort(function(a, b) { return b.timestamp - a.timestamp; });

        var tbody = document.getElementById('alerts-body');
        tbody.innerHTML = '';
        alerts.slice(0, 100).forEach(function(a) {
            var tr = document.createElement('tr');
            var inflowClass = a.net_inflow >= 0 ? 'positive' : 'negative';
            var macdStr = a.macd_confirmed ? '<span class="macd-ok">YES</span>' : (a.macd_kline_count < 35 ? 'N/A' : 'NO');
            var symbolStr = a.symbol ? ' [' + a.symbol + ']' : '';
            tr.innerHTML =
                '<td>' + a.id + '</td>' +
                '<td>' + a.time + '</td>' +
                '<td style="color:#888;font-size:10px;">' + (a._group_name||'') + '</td>' +
                '<td><a class="mint-link" href="https://1keeper.com/sol/token/' + a.mint + '" target="_blank">' + a.mint.substring(0,10) + '...</a>' + symbolStr + '</td>' +
                '<td class="' + inflowClass + '">$' + formatMoney(a.net_inflow) + '</td>' +
                '<td class="' + inflowClass + '">' + (a.net_inflow_mcap_ratio||0).toFixed(1) + '%</td>' +
                '<td>$' + formatMoney(a.mcap) + '</td>' +
                '<td>' + a.buy_user_count + '/' + a.sell_user_count + '</td>' +
                '<td>' + a.buy_count + '/' + a.sell_count + '</td>' +
                '<td>' + a.buy_no_sell_count + ' ($' + formatMoney(a.buy_no_sell_amount) + ')</td>' +
                '<td>' + a.repeat_buyer_count + '</td>' +
                '<td>' + a.anomaly_count + ' (' + ((a.anomaly_ratio||0)*100).toFixed(0) + '%)</td>' +
                '<td>' + a.new_user_count + ' (' + ((a.new_user_ratio||0)*100).toFixed(0) + '%)</td>' +
                '<td>' + (a.low_freq_count || 0) + '</td>' +
                '<td>' + macdStr + '</td>';
            tbody.appendChild(tr);
        });
    }

    // ============ 对照组面板 ============
    var editingGroupId = null;  // 当前正在编辑的组ID

    function updateGroupsPanel(groups) {
        var container = document.getElementById('groups-container');
        container.innerHTML = '';
        groups.forEach(function(g) {
            var card = document.createElement('div');
            card.className = 'group-card' + (g.enabled ? '' : ' disabled');
            card.id = 'group-card-' + g.group_id;

            if (editingGroupId === g.group_id) {
                // 编辑模式
                var p = g.params;
                card.innerHTML =
                    '<div class="group-edit-row"><label>组名:</label><input type="text" id="edit-name-' + g.group_id + '" value="' + g.name + '" style="width:120px;"></div>' +
                    '<div class="group-edit-row"><label>净流入/市值 >=</label><input type="number" id="edit-pct-' + g.group_id + '" value="' + p.net_inflow_mcap_pct + '" step="0.5"> %</div>' +
                    '<div class="group-edit-row"><label>交易笔数 >=</label><input type="number" id="edit-trades-' + g.group_id + '" value="' + p.min_trade_count + '" step="1"></div>' +
                    '<div class="group-edit-row"><label>买入人数 >=</label><input type="number" id="edit-buyers-' + g.group_id + '" value="' + p.min_buy_user_count + '" step="1"></div>' +
                    '<div class="group-edit-row"><label>未卖出人数 >=</label><input type="number" id="edit-bns-' + g.group_id + '" value="' + p.min_buy_no_sell_count + '" step="1"></div>' +
                    '<div class="group-edit-row"><label>MACD确认:</label><input type="checkbox" id="edit-macd-' + g.group_id + '"' + (p.require_macd ? ' checked' : '') + '></div>' +
                    '<div class="group-edit-row"><label>低频用户:</label><input type="checkbox" id="edit-lowfreq-' + g.group_id + '"' + (p.require_low_freq ? ' checked' : '') + '></div>' +
                    '<div class="group-edit-row"><label>冷却(秒):</label><input type="number" id="edit-cd-' + g.group_id + '" value="' + (p.cooldown_seconds || 0) + '"></div>' +
                    '<div class="group-actions" style="margin-top:8px;">' +
                        '<button class="btn-save" onclick="saveGroup(' + g.group_id + ')">保存</button>' +
                        '<button class="btn-toggle" onclick="cancelEdit()">取消</button>' +
                    '</div>';
            } else {
                // 展示模式
                card.innerHTML =
                    '<div class="group-name">' + g.name + '</div>' +
                    '<div class="group-param">净流入/市值 >= ' + g.params.net_inflow_mcap_pct + '%</div>' +
                    '<div class="group-param">交易笔数 >= ' + g.params.min_trade_count + '</div>' +
                    '<div class="group-param">买入人数 >= ' + g.params.min_buy_user_count + '</div>' +
                    '<div class="group-param">未卖出人数 >= ' + g.params.min_buy_no_sell_count + '</div>' +
                    '<div class="group-param">MACD要求: ' + (g.params.require_macd ? 'YES' : 'NO') + '</div>' +
                    '<div class="group-param">低频用户: ' + (g.params.require_low_freq ? 'YES' : 'NO') + '</div>' +
                    '<div class="group-param">冷却: ' + formatCooldown(g.params.cooldown_seconds) + '</div>' +
                    '<div class="group-stat">信号数: ' + g.stats.alert_count + '</div>' +
                    '<div class="group-actions">' +
                        '<button class="btn-edit" onclick="editGroup(' + g.group_id + ')">编辑</button>' +
                        '<button class="btn-toggle" onclick="toggleGroup(' + g.group_id + ')">' + (g.enabled ? '禁用' : '启用') + '</button>' +
                        '<button class="btn-delete" onclick="deleteGroup(' + g.group_id + ')">删除</button>' +
                    '</div>';
            }
            container.appendChild(card);
        });
    }

    function editGroup(gid) {
        editingGroupId = gid;
        updateGroupsPanel(cachedData.groups);
    }

    function cancelEdit() {
        editingGroupId = null;
        updateGroupsPanel(cachedData.groups);
    }

    function saveGroup(gid) {
        var name = document.getElementById('edit-name-' + gid).value;
        var pct = parseFloat(document.getElementById('edit-pct-' + gid).value);
        var trades = parseInt(document.getElementById('edit-trades-' + gid).value);
        var buyers = parseInt(document.getElementById('edit-buyers-' + gid).value);
        var bns = parseInt(document.getElementById('edit-bns-' + gid).value);
        var macd = document.getElementById('edit-macd-' + gid).checked;
        var lowfreq = document.getElementById('edit-lowfreq-' + gid).checked;
        var cd = parseInt(document.getElementById('edit-cd-' + gid).value) || 0;

        fetch('/api/groups/' + gid, {
            method: 'PUT',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({
                name: name,
                params: {
                    net_inflow_mcap_pct: pct,
                    min_trade_count: trades,
                    min_buy_user_count: buyers,
                    min_buy_no_sell_count: bns,
                    require_macd: macd,
                    require_low_freq: lowfreq,
                    cooldown_seconds: cd
                }
            })
        }).then(function() {
            editingGroupId = null;
            updateData();
        });
    }

    function toggleAddForm() {
        var form = document.getElementById('add-group-form');
        form.style.display = form.style.display === 'none' ? 'block' : 'none';
    }

    function addGroup() {
        var name = document.getElementById('new-group-name').value;
        var pct = parseFloat(document.getElementById('new-net-pct').value);
        var trades = parseInt(document.getElementById('new-min-trades').value);
        var buyers = parseInt(document.getElementById('new-min-buyers').value);
        var bns = parseInt(document.getElementById('new-min-bns').value);
        var macd = document.getElementById('new-require-macd').checked;
        var lowfreq = document.getElementById('new-require-lowfreq').checked;
        var cd = document.getElementById('new-cooldown').value;

        fetch('/api/groups', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({
                name: name,
                params: {
                    net_inflow_mcap_pct: pct,
                    min_trade_count: trades,
                    min_buy_user_count: buyers,
                    min_buy_no_sell_count: bns,
                    require_macd: macd,
                    require_low_freq: lowfreq,
                    cooldown_seconds: cd ? parseInt(cd) : 0
                }
            })
        }).then(function() { toggleAddForm(); updateData(); });
    }

    function toggleGroup(gid) {
        fetch('/api/groups/' + gid + '/toggle', { method: 'POST' }).then(function() { updateData(); });
    }

    function deleteGroup(gid) {
        if (confirm('确定删除该对照组？')) {
            fetch('/api/groups/' + gid, { method: 'DELETE' }).then(function() { updateData(); });
        }
    }

    // ============ 信号质量统计 ============
    function updateQuality(groups, distribution) {
        var tbody = document.getElementById('quality-body');
        tbody.innerHTML = '';
        groups.forEach(function(g) {
            if (!g.quality) return;
            var q = g.quality;
            var tr = document.createElement('tr');
            tr.innerHTML =
                '<td style="color:#00ff88;">' + g.name + '</td>' +
                '<td>' + q.total + '</td>' +
                '<td>' + q.macd_confirmed + '</td>' +
                '<td>' + q.macd_rate + '%</td>' +
                '<td>$' + formatMoney(q.avg_net_inflow) + '</td>' +
                '<td>' + q.avg_ratio.toFixed(1) + '%</td>' +
                '<td>' + q.avg_buy_users.toFixed(1) + '</td>' +
                '<td>' + q.avg_bns.toFixed(1) + '</td>' +
                '<td>' + q.anomaly_pct + '%</td>';
            tbody.appendChild(tr);
        });

        // 分布表
        var dbody = document.getElementById('distribution-body');
        dbody.innerHTML = '';
        if (distribution) {
            distribution.forEach(function(d) {
                var tr = document.createElement('tr');
                tr.innerHTML =
                    '<td>' + d.range + '</td>' +
                    '<td>' + d.count + '</td>' +
                    '<td>' + d.macd_count + '</td>' +
                    '<td>' + d.macd_rate + '%</td>' +
                    '<td>' + d.pct + '%</td>';
                dbody.appendChild(tr);
            });
        }
    }

    // ============ 新币列表 ============
    function updateNewTokens(tokens) {
        var container = document.getElementById('new-tokens-container');
        if (!tokens || tokens.length === 0) {
            container.innerHTML = '<span style="color:#666;">暂无新币</span>';
            return;
        }
        container.innerHTML = '';
        tokens.forEach(function(t) {
            var item = document.createElement('div');
            item.className = 'new-token-item';
            item.innerHTML =
                '<span class="time">' + t.time + '</span> ' +
                '<span class="symbol">' + t.symbol + '</span> ' +
                '<a class="mint-link" href="https://1keeper.com/sol/token/' + t.address + '" target="_blank">' + t.address.substring(0,10) + '...</a> ' +
                '<span style="color:#666;">' + (t.name || '') + '</span>';
            container.appendChild(item);
        });
    }

    // ============ 全局冷却时间设置 ============
    function setGlobalCooldown() {
        var val = parseInt(document.getElementById('global-cooldown').value) || 0;
        fetch('/api/global_cooldown', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({cooldown_seconds: val})
        }).then(function(r) { return r.json(); }).then(function(data) {
            if (data.ok) {
                document.getElementById('cooldown-hint').textContent = '(已设置: ' + formatCooldown(val) + ')';
                updateData();
            }
        });
    }

    // ============ 定时刷新 ============
    setInterval(updateData, 2000);
    updateData();
    </script>
</body>
</html>
"""

@app.route('/')
def index():
    return render_template_string(HTML_TEMPLATE)

@app.route('/api/state')
def api_state():
    """主状态API：包含统计、对照组、预警、信号质量"""
    groups_data = []
    all_alerts = []

    for g in state.param_groups:
        gd = g.to_dict()
        gd['alerts'] = list(g.alerts)[:50]
        all_alerts.extend(list(g.alerts))

        # 计算该组的信号质量
        alerts_list = list(g.alerts)
        if alerts_list:
            total = len(alerts_list)
            macd_confirmed = sum(1 for a in alerts_list if a.get('macd_confirmed'))
            avg_net_inflow = sum(a.get('net_inflow', 0) for a in alerts_list) / total
            avg_ratio = sum(a.get('net_inflow_mcap_ratio', 0) for a in alerts_list) / total
            avg_buy_users = sum(a.get('buy_user_count', 0) for a in alerts_list) / total
            avg_bns = sum(a.get('buy_no_sell_count', 0) for a in alerts_list) / total
            anomaly_pct = sum(1 for a in alerts_list if a.get('anomaly_count', 0) > 0) / total * 100

            gd['quality'] = {
                'total': total,
                'macd_confirmed': macd_confirmed,
                'macd_rate': round(macd_confirmed / total * 100, 1) if total > 0 else 0,
                'avg_net_inflow': round(avg_net_inflow, 2),
                'avg_ratio': round(avg_ratio, 2),
                'avg_buy_users': round(avg_buy_users, 1),
                'avg_bns': round(avg_bns, 1),
                'anomaly_pct': round(anomaly_pct, 1),
            }
        else:
            gd['quality'] = {
                'total': 0, 'macd_confirmed': 0, 'macd_rate': 0,
                'avg_net_inflow': 0, 'avg_ratio': 0, 'avg_buy_users': 0,
                'avg_bns': 0, 'anomaly_pct': 0,
            }

        groups_data.append(gd)

    # 净流入/市值分布统计
    distribution = compute_distribution(all_alerts)

    return jsonify({
        'status': state.status,
        'last_update': state.last_update,
        'stats': state.stats,
        'groups': groups_data,
        'quality_distribution': distribution,
        'new_tokens': list(state.recent_new_tokens)[:50],
        'platform_counts': ingestor.platform_counts,
        'platform_filter': ingestor.platform_filter,
    })


def compute_distribution(all_alerts):
    """计算净流入/市值分布"""
    if not all_alerts:
        return []

    # 去重（同一个mint+timestamp只算一次）
    seen = set()
    unique_alerts = []
    for a in all_alerts:
        key = (a.get('mint', ''), round(a.get('timestamp', 0), 1))
        if key not in seen:
            seen.add(key)
            unique_alerts.append(a)

    total = len(unique_alerts)
    if total == 0:
        return []

    buckets = [
        ('1-3%', 1, 3),
        ('3-5%', 3, 5),
        ('5-10%', 5, 10),
        ('10-20%', 10, 20),
        ('20-50%', 20, 50),
        ('50%+', 50, 99999),
    ]

    result = []
    for label, lo, hi in buckets:
        matching = [a for a in unique_alerts if lo <= a.get('net_inflow_mcap_ratio', 0) < hi]
        count = len(matching)
        macd_count = sum(1 for a in matching if a.get('macd_confirmed'))
        result.append({
            'range': label,
            'count': count,
            'macd_count': macd_count,
            'macd_rate': round(macd_count / count * 100, 1) if count > 0 else 0,
            'pct': round(count / total * 100, 1),
        })

    return result


# ============================================
# 对照组管理API
# ============================================

@app.route('/api/groups', methods=['POST'])
def api_add_group():
    """添加对照组"""
    data = request.get_json()
    name = data.get('name', '新对照组')
    params = data.get('params', {})
    group = state.add_group(name, params)
    logger.info(f"添加对照组: {name} (ID={group.group_id}), 参数: {params}")
    return jsonify({'ok': True, 'group_id': group.group_id})

@app.route('/api/groups/<int:gid>/toggle', methods=['POST'])
def api_toggle_group(gid):
    """启用/禁用对照组"""
    group = state.get_group(gid)
    if group:
        group.enabled = not group.enabled
        logger.info(f"对照组 '{group.name}' (ID={gid}) {'启用' if group.enabled else '禁用'}")
        return jsonify({'ok': True, 'enabled': group.enabled})
    return jsonify({'ok': False, 'error': 'not found'}), 404

@app.route('/api/groups/<int:gid>', methods=['DELETE'])
def api_delete_group(gid):
    """删除对照组"""
    group = state.get_group(gid)
    if group:
        logger.info(f"删除对照组: '{group.name}' (ID={gid})")
        state.remove_group(gid)
        return jsonify({'ok': True})
    return jsonify({'ok': False, 'error': 'not found'}), 404

@app.route('/api/groups/<int:gid>', methods=['PUT'])
def api_update_group(gid):
    """更新对照组参数"""
    group = state.get_group(gid)
    if not group:
        return jsonify({'ok': False, 'error': 'not found'}), 404

    data = request.get_json()
    params = data.get('params', {})
    if 'name' in data:
        group.name = data['name']
    if 'net_inflow_mcap_pct' in params:
        group.net_inflow_mcap_pct = float(params['net_inflow_mcap_pct'])
    if 'min_trade_count' in params:
        group.min_trade_count = int(params['min_trade_count'])
    if 'min_buy_user_count' in params:
        group.min_buy_user_count = int(params['min_buy_user_count'])
    if 'min_buy_no_sell_count' in params:
        group.min_buy_no_sell_count = int(params['min_buy_no_sell_count'])
    if 'require_macd' in params:
        group.require_macd = bool(params['require_macd'])
    if 'require_low_freq' in params:
        group.require_low_freq = bool(params['require_low_freq'])
    if 'cooldown_seconds' in params:
        group.cooldown_seconds = params['cooldown_seconds']

    logger.info(f"更新对照组 '{group.name}' (ID={gid}) 参数")
    return jsonify({'ok': True})


@app.route('/api/global_cooldown', methods=['POST'])
def api_set_global_cooldown():
    """设置所有对照组的冷却时间"""
    data = request.get_json()
    cooldown = data.get('cooldown_seconds', 1800)
    for group in state.param_groups:
        group.cooldown_seconds = cooldown
    logger.info(f"设置全局冷却时间: {cooldown}秒 ({cooldown/60:.0f}分钟)")
    return jsonify({'ok': True, 'cooldown_seconds': cooldown})


@app.route('/api/platform_filter', methods=['POST'])
def api_set_platform_filter():
    """设置平台过滤"""
    data = request.get_json()
    platforms = data.get('platforms', [])
    ingestor.platform_filter = platforms
    if platforms:
        logger.info(f"设置平台过滤: {platforms}")
    else:
        logger.info("取消平台过滤（接受所有平台）")
    return jsonify({'ok': True, 'filter': platforms})


# ============================================
# 主程序
# ============================================

# 初始化各模块
db = DBManager(sqlite_path='trading_monitor.db')
window_engine = SlidingWindowEngine()
macd_confirmer = MACDConfirmer()
user_profiler = UserProfiler(db)
ingestor = TradeIngestor(db, window_engine, macd_confirmer)
ingestor.on_alert_callback = on_alert_check
ingestor.on_new_token_callback = on_new_token


async def background_sync():
    """后台线程同步ClickHouse数据（不阻塞WebSocket事件循环）
    clickhouse_driver是同步库，ch.execute()会阻塞事件循环，
    必须放到线程池里执行"""
    try:
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, db.sync_from_clickhouse_blocking, 48)
        logger.info("ClickHouse数据同步完成")
    except Exception as e:
        logger.error(f"ClickHouse数据同步失败（不影响运行）: {e}")


async def main():
    """主异步入口"""
    global state

    # 1. 初始化SQLite
    logger.info("初始化数据库...")
    db.init_sqlite()

    # 2. 从ClickHouse同步历史数据（后台任务，不阻塞WebSocket）
    logger.info("后台启动ClickHouse同步...")
    sync_task = asyncio.create_task(background_sync())

    # 3. 立即启动WebSocket（不等同步完成）
    state.status = 'running'
    logger.info("启动WebSocket数据接收...")

    # 定期清理任务
    cleanup_task = asyncio.create_task(periodic_cleanup())

    try:
        await ingestor.start()
    finally:
        cleanup_task.cancel()
        sync_task.cancel()


async def periodic_cleanup():
    """定期清理：不活跃代币、旧数据"""
    while True:
        await asyncio.sleep(300)  # 每5分钟
        try:
            window_engine.cleanup_inactive(max_idle_seconds=300)
            db.cleanup_old_data(keep_hours=72)
        except Exception as e:
            logger.error(f"清理失败: {e}")


def run_flask():
    """在独立线程中运行Flask"""
    app.run(host='0.0.0.0', port=8080, debug=False, use_reloader=False)


if __name__ == '__main__':
    # 启动Flask Web（守护线程）
    flask_thread = threading.Thread(target=run_flask, daemon=True)
    flask_thread.start()
    logger.info("Web界面启动: http://localhost:8080")

    # 启动主异步循环
    asyncio.run(main())
