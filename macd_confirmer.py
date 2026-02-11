# -*- coding: utf-8 -*-
"""
MACD/布林带确认模块
- 维护30秒K线（内存，匹配meme币短生命周期）
- 计算MACD（12, 26, 9）→ 35根K线≈17.5分钟即可出数据
- 计算布林带（20周期, 2倍标准差）
- 检测关键信号：金叉、底背离、零轴穿越、布林带下轨反弹、挤压突破
"""

from typing import Dict, Optional
import logging

logger = logging.getLogger(__name__)

KLINE_INTERVAL = 30   # 30秒K线（匹配meme币短生命周期，35根≈17.5分钟即可计算MACD）
MAX_KLINES = 100      # 保留最近100根 ≈ 50分钟

# MACD标准参数
FAST_PERIOD = 12
SLOW_PERIOD = 26
SIGNAL_PERIOD = 9

# 布林带参数
BB_PERIOD = 20
BB_STD_MULT = 2.0


class MACDConfirmer:
    """3分钟K线 MACD/布林带确认器"""

    def __init__(self):
        self.token_klines: Dict[str, list] = {}     # mint → [已闭合K线]
        self.token_current: Dict[str, dict] = {}    # mint → 当前未闭合K线

    def on_trade(self, mint: str, timestamp: float, price: float, volume_usd: float):
        """每笔交易更新3分钟K线"""
        kline_start = (int(timestamp) // KLINE_INTERVAL) * KLINE_INTERVAL

        if mint not in self.token_current:
            # 第一笔交易，初始化
            self.token_current[mint] = {
                'start': kline_start,
                'open': price,
                'high': price,
                'low': price,
                'close': price,
                'volume': volume_usd,
            }
            self.token_klines[mint] = []
            return

        current = self.token_current[mint]

        if kline_start > current['start']:
            # 当前K线闭合，存入历史
            if mint not in self.token_klines:
                self.token_klines[mint] = []
            self.token_klines[mint].append(current.copy())

            # 只保留最近N根
            if len(self.token_klines[mint]) > MAX_KLINES:
                self.token_klines[mint] = self.token_klines[mint][-MAX_KLINES:]

            # 开始新K线
            self.token_current[mint] = {
                'start': kline_start,
                'open': price,
                'high': price,
                'low': price,
                'close': price,
                'volume': volume_usd,
            }
        else:
            # 更新当前K线
            current['high'] = max(current['high'], price)
            current['low'] = min(current['low'], price)
            current['close'] = price
            current['volume'] += volume_usd

    def check_confirmation(self, mint: str) -> dict:
        """
        检查MACD/布林带是否在关键点

        返回:
            dict: confirmed=True/False + 各信号详情
        """
        klines = self.token_klines.get(mint, [])

        # 数据不足：MACD至少需要 SLOW_PERIOD + SIGNAL_PERIOD 根K线
        min_required = SLOW_PERIOD + SIGNAL_PERIOD
        if len(klines) < min_required:
            return {
                'confirmed': False,
                'reason': 'insufficient_data',
                'kline_count': len(klines),
                'required': min_required,
            }

        closes = [k['close'] for k in klines]

        # === MACD ===
        macd_result = self._compute_macd(closes)

        # === 布林带 ===
        bb_result = self._compute_bollinger(closes)

        # === 综合判断 ===
        signals = {
            'golden_cross': macd_result['golden_cross'],
            'bottom_divergence': macd_result['bottom_divergence'],
            'zero_cross': macd_result['zero_cross'],
            'histogram_expanding': macd_result['histogram_expanding'],
            'near_lower_band': bb_result['near_lower_band'],
            'squeeze_breakout': bb_result['squeeze_breakout'],
        }

        is_confirmed = any(signals.values())

        return {
            'confirmed': is_confirmed,
            'kline_count': len(klines),
            'signals': signals,
            'macd_value': macd_result['macd_line'],
            'signal_value': macd_result['signal_line'],
            'histogram': macd_result['histogram'],
            'bb_upper': bb_result['upper'],
            'bb_middle': bb_result['middle'],
            'bb_lower': bb_result['lower'],
            'bb_bandwidth': bb_result['bandwidth'],
            'current_price': closes[-1],
        }

    def get_kline_count(self, mint: str) -> int:
        """获取某个代币已有的K线数量"""
        return len(self.token_klines.get(mint, []))

    # ============================================
    # MACD计算
    # ============================================

    def _compute_macd(self, closes: list) -> dict:
        """计算MACD指标"""
        ema_fast = self._ema(closes, FAST_PERIOD)
        ema_slow = self._ema(closes, SLOW_PERIOD)

        if not ema_fast or not ema_slow:
            return self._empty_macd()

        # MACD线 = 快线EMA - 慢线EMA
        # 对齐长度（慢线比快线短）
        offset = len(ema_fast) - len(ema_slow)
        macd_line = [ema_fast[offset + i] - ema_slow[i] for i in range(len(ema_slow))]

        # 信号线 = MACD的9周期EMA
        signal_line = self._ema(macd_line, SIGNAL_PERIOD)

        if not signal_line:
            return self._empty_macd()

        # 柱状图 = MACD - Signal
        offset2 = len(macd_line) - len(signal_line)
        histogram = [macd_line[offset2 + i] - signal_line[i] for i in range(len(signal_line))]

        # 检测信号
        golden_cross = False
        zero_cross = False
        bottom_divergence = False
        histogram_expanding = False

        if len(histogram) >= 2:
            # 金叉：柱状图从负转正
            golden_cross = histogram[-2] < 0 and histogram[-1] > 0

            # 柱状图扩张（动能增强）
            histogram_expanding = (histogram[-1] > 0 and
                                   histogram[-1] > histogram[-2])

        if len(macd_line) >= 2:
            # 零轴穿越：MACD从负值穿到正值
            zero_cross = macd_line[-2] < 0 and macd_line[-1] > 0

        # 底背离检测
        bottom_divergence = self._check_bottom_divergence(closes, macd_line)

        return {
            'macd_line': round(macd_line[-1], 8) if macd_line else 0,
            'signal_line': round(signal_line[-1], 8) if signal_line else 0,
            'histogram': round(histogram[-1], 8) if histogram else 0,
            'golden_cross': golden_cross,
            'zero_cross': zero_cross,
            'bottom_divergence': bottom_divergence,
            'histogram_expanding': histogram_expanding,
        }

    def _empty_macd(self):
        return {
            'macd_line': 0, 'signal_line': 0, 'histogram': 0,
            'golden_cross': False, 'zero_cross': False,
            'bottom_divergence': False, 'histogram_expanding': False,
        }

    # ============================================
    # 布林带计算
    # ============================================

    def _compute_bollinger(self, closes: list) -> dict:
        """计算布林带"""
        if len(closes) < BB_PERIOD:
            return self._empty_bb()

        window = closes[-BB_PERIOD:]
        middle = sum(window) / BB_PERIOD
        variance = sum((x - middle) ** 2 for x in window) / BB_PERIOD
        std = variance ** 0.5

        upper = middle + BB_STD_MULT * std
        lower = middle - BB_STD_MULT * std

        current_price = closes[-1]

        # 带宽（衡量波动率）
        bandwidth = (upper - lower) / middle * 100 if middle > 0 else 0

        # 触及下轨（价格在下轨附近2%以内）
        near_lower_band = current_price <= lower * 1.02 if lower > 0 else False

        # 挤压后突破上轨
        # 挤压判定：带宽 < 5%
        squeeze = bandwidth < 5.0
        squeeze_breakout = squeeze and current_price > upper

        return {
            'upper': round(upper, 10),
            'middle': round(middle, 10),
            'lower': round(lower, 10),
            'bandwidth': round(bandwidth, 2),
            'near_lower_band': near_lower_band,
            'squeeze_breakout': squeeze_breakout,
        }

    def _empty_bb(self):
        return {
            'upper': 0, 'middle': 0, 'lower': 0, 'bandwidth': 0,
            'near_lower_band': False, 'squeeze_breakout': False,
        }

    # ============================================
    # 工具方法
    # ============================================

    @staticmethod
    def _ema(data: list, period: int) -> list:
        """指数移动平均"""
        if len(data) < period:
            return []
        multiplier = 2.0 / (period + 1)
        ema = [sum(data[:period]) / period]  # 初始值用SMA
        for price in data[period:]:
            ema.append((price - ema[-1]) * multiplier + ema[-1])
        return ema

    @staticmethod
    def _check_bottom_divergence(prices: list, macd: list) -> bool:
        """
        底背离检测：价格创新低，但MACD没有创新低
        简化方法：比较最近数据的前半段和后半段
        """
        min_len = min(len(prices), len(macd))
        if min_len < 10:
            return False

        # 取最后min_len个数据对齐
        p = prices[-min_len:]
        m = macd[-min_len:]

        half = min_len // 2

        price_min_first = min(p[:half])
        price_min_second = min(p[half:])
        macd_min_first = min(m[:half])
        macd_min_second = min(m[half:])

        # 价格创新低，但MACD没有创新低 = 底背离
        return price_min_second < price_min_first and macd_min_second > macd_min_first
