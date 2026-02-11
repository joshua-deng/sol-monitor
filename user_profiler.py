# -*- coding: utf-8 -*-
"""
用户画像分析模块（第三层）
- 对买入未卖出的用户做深入分析
- SQLite优先，数据不足时fallback到ClickHouse
- 检测：24h交易次数、48h平均买入、异常用户、新用户
"""

import time
import logging

logger = logging.getLogger(__name__)


class UserProfiler:
    """用户行为画像分析"""

    def __init__(self, db_manager):
        self.db = db_manager

    def analyze_users(self, makers, mint, current_buy_amounts=None):
        """
        分析买入未卖出用户的画像

        参数:
            makers: list[str] - 买入未卖出的maker地址列表
            mint: str - 当前代币地址
            current_buy_amounts: dict[str, float] - 每个maker在当前窗口的买入金额
                                                     用于异常检测

        返回:
            dict - 第三层分析结果
        """
        if not makers:
            return self._empty_result()

        current_time = time.time()
        current_buy_amounts = current_buy_amounts or {}

        # 优先查SQLite，检查是否有足够数据
        # 判断逻辑：抽查第一个maker是否有48h数据
        use_sqlite = self.db.has_sufficient_data(makers[0], hours_needed=24)

        if use_sqlite:
            user_history = self.db.query_user_history_sqlite(makers, current_time)
        else:
            user_history = self.db.query_user_history_clickhouse(makers, mint, current_time)

        if not user_history:
            return self._empty_result()

        # 分析每个用户
        anomaly_count = 0           # 异常用户数
        anomaly_amount = 0.0        # 异常用户买入金额
        new_user_count = 0          # 新用户数（24h sell=0）
        new_user_amount = 0.0       # 新用户买入金额
        total_tx_24h = 0            # 所有用户24h总交易次数
        high_freq_count = 0         # 高频用户数（24h>50笔）

        user_details = []

        for row in user_history:
            maker = row[0]
            buy_24h = row[1] or 0
            sell_24h = row[2] or 0
            avg_buy_48h = row[3] or 0

            total_tx_24h += buy_24h + sell_24h

            # 当前窗口的买入金额
            current_buy = current_buy_amounts.get(maker, 0)

            # 异常检测：本次买入 > 1.2倍 × 48h均值
            is_anomaly = False
            if avg_buy_48h > 0 and current_buy >= 1.2 * avg_buy_48h:
                is_anomaly = True
                anomaly_count += 1
                anomaly_amount += current_buy

            # 新用户/长期用户：24h卖出次数=0
            is_new = False
            if sell_24h == 0:
                is_new = True
                new_user_count += 1
                new_user_amount += current_buy

            # 高频用户（可能是机器人）
            if buy_24h > 50:
                high_freq_count += 1

            user_details.append({
                'maker': maker,
                'buy_24h': buy_24h,
                'sell_24h': sell_24h,
                'avg_buy_48h': round(avg_buy_48h, 2),
                'current_buy': round(current_buy, 2),
                'is_anomaly': is_anomaly,
                'is_new': is_new,
            })

        total_users = len(makers)

        return {
            'total_users': total_users,
            'analyzed_users': len(user_history),
            'data_source': 'sqlite' if use_sqlite else 'clickhouse',

            # 异常用户
            'anomaly_count': anomaly_count,
            'anomaly_ratio': round(anomaly_count / total_users, 3) if total_users > 0 else 0,
            'anomaly_amount': round(anomaly_amount, 2),

            # 新用户
            'new_user_count': new_user_count,
            'new_user_ratio': round(new_user_count / total_users, 3) if total_users > 0 else 0,
            'new_user_amount': round(new_user_amount, 2),

            # 高频用户（机器人嫌疑）
            'high_freq_count': high_freq_count,
            'high_freq_ratio': round(high_freq_count / total_users, 3) if total_users > 0 else 0,

            # 平均交易频率
            'avg_tx_24h': round(total_tx_24h / total_users, 1) if total_users > 0 else 0,

            # 明细（可选，用于展示）
            'user_details': user_details,
        }

    def check_low_freq_users(self, makers, mint):
        """
        检查是否存在低频用户（真实交易者）

        低频用户定义：24h内 买次数>1且<5，卖次数>1且<5
        这类用户不是机器人（交易频率不高），也不是纯新手（有买有卖经验）

        参数:
            makers: list[str] - 窗口内所有maker地址（>50U的）
            mint: str - 当前代币地址

        返回:
            dict - low_freq_count, low_freq_makers
        """
        if not makers:
            return {'low_freq_count': 0, 'low_freq_makers': []}

        current_time = time.time()

        # 优先查SQLite
        use_sqlite = self.db.has_sufficient_data(makers[0], hours_needed=24)

        if use_sqlite:
            user_history = self.db.query_user_history_sqlite(makers, current_time)
        else:
            user_history = self.db.query_user_history_clickhouse(makers, mint, current_time)

        if not user_history:
            return {'low_freq_count': 0, 'low_freq_makers': []}

        low_freq_makers = []
        for row in user_history:
            maker = row[0]
            buy_24h = row[1] or 0
            sell_24h = row[2] or 0

            # 低频用户：买次数>1且<5，卖次数>1且<5
            if 1 < buy_24h < 5 and 1 < sell_24h < 5:
                low_freq_makers.append(maker)

        return {
            'low_freq_count': len(low_freq_makers),
            'low_freq_makers': low_freq_makers,
        }

    def _empty_result(self):
        """空结果"""
        return {
            'total_users': 0,
            'analyzed_users': 0,
            'data_source': 'none',
            'anomaly_count': 0,
            'anomaly_ratio': 0,
            'anomaly_amount': 0,
            'new_user_count': 0,
            'new_user_ratio': 0,
            'new_user_amount': 0,
            'high_freq_count': 0,
            'high_freq_ratio': 0,
            'avg_tx_24h': 0,
            'user_details': [],
        }
