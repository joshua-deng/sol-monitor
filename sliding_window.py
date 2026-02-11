# -*- coding: utf-8 -*-
"""
30秒滑动窗口引擎
- 第一层（>1U）：买卖次数、人数、交易量、净流入
- 第二层（>50U）：买入未卖出用户数/金额/占比、复购用户、平均买入
- 每个代币维护一个deque，增量更新
"""

from collections import deque, defaultdict
from dataclasses import dataclass, field
from typing import Dict, Set, Optional
import logging

logger = logging.getLogger(__name__)

TOTAL_SUPPLY = 1e9
WINDOW_SIZE = 30  # 秒
LAYER1_MIN_USD = 1.0
LAYER2_MIN_USD = 50.0


@dataclass
class TokenWindowState:
    """单个代币的滑动窗口状态"""
    mint: str

    # 交易缓冲区（30秒窗口内的所有交易）
    trades: deque = field(default_factory=lambda: deque(maxlen=10000))

    # 价格追踪
    latest_price: float = 0.0
    first_price: float = 0.0

    # 第一层聚合值（增量维护）
    buy_count: int = 0
    sell_count: int = 0
    buy_volume_usd: float = 0.0
    sell_volume_usd: float = 0.0


class SlidingWindowEngine:
    """30秒滑动窗口引擎"""

    def __init__(self):
        self.tokens: Dict[str, TokenWindowState] = {}

    def on_trade(self, trade) -> Optional[dict]:
        """
        处理一笔交易，返回第一层指标
        trade: TradeRecord (from trade_ingestor.py)
        """
        mint = trade.mint

        if mint not in self.tokens:
            self.tokens[mint] = TokenWindowState(mint=mint)

        state = self.tokens[mint]
        cutoff = trade.timestamp - WINDOW_SIZE

        # 1. 踢掉过期交易
        while state.trades and state.trades[0].timestamp < cutoff:
            old = state.trades.popleft()
            self._remove_aggregate(state, old)

        # 2. 添加新交易
        state.trades.append(trade)
        self._add_aggregate(state, trade)

        # 3. 更新价格
        state.latest_price = trade.price
        if state.first_price == 0:
            state.first_price = trade.price

        # 4. 计算第一层指标
        return self._compute_layer1(state)

    def compute_layer2(self, mint) -> Optional[dict]:
        """
        按需计算第二层指标（>50U）
        在预警触发后调用
        """
        state = self.tokens.get(mint)
        if not state:
            return None

        # 按maker汇总买卖
        maker_buys = defaultdict(float)       # maker → 总买入金额
        maker_sells = defaultdict(float)      # maker → 总卖出金额
        maker_buy_count = defaultdict(int)    # maker → 买入次数

        for t in state.trades:
            if t.amount_usd < LAYER2_MIN_USD:
                continue
            if t.is_buy:
                maker_buys[t.maker] += t.amount_usd
                maker_buy_count[t.maker] += 1
            else:
                maker_sells[t.maker] += t.amount_usd

        # 买入未卖出用户（窗口内买了但没卖的）
        buy_no_sell_makers = {}
        for maker, buy_amt in maker_buys.items():
            sell_amt = maker_sells.get(maker, 0)
            if sell_amt == 0:  # 在窗口内完全没卖出
                buy_no_sell_makers[maker] = buy_amt

        total_buy = sum(maker_buys.values())
        buy_no_sell_amount = sum(buy_no_sell_makers.values())

        # 复购用户（窗口内买>=2次）
        repeat_buyer_count = sum(1 for c in maker_buy_count.values() if c >= 2)

        # 平均买入
        avg_buy = total_buy / len(maker_buys) if maker_buys else 0

        return {
            'buy_no_sell_count': len(buy_no_sell_makers),
            'buy_no_sell_amount': round(buy_no_sell_amount, 2),
            'buy_no_sell_ratio': round(buy_no_sell_amount / total_buy, 3) if total_buy > 0 else 0,
            'repeat_buyer_count': repeat_buyer_count,
            'avg_buy_amount': round(avg_buy, 2),
            'buy_no_sell_makers': list(buy_no_sell_makers.keys()),  # 传给第三层用
        }

    def get_state(self, mint) -> Optional[TokenWindowState]:
        """获取某个代币的窗口状态"""
        return self.tokens.get(mint)

    def get_active_token_count(self) -> int:
        """当前活跃代币数量"""
        return len(self.tokens)

    def cleanup_inactive(self, max_idle_seconds=300):
        """清理长时间无交易的代币（释放内存）"""
        import time
        now = time.time()
        to_remove = []
        for mint, state in self.tokens.items():
            if state.trades:
                last_trade_time = state.trades[-1].timestamp
                if now - last_trade_time > max_idle_seconds:
                    to_remove.append(mint)
            else:
                to_remove.append(mint)

        for mint in to_remove:
            del self.tokens[mint]

        if to_remove:
            logger.debug(f"清理{len(to_remove)}个不活跃代币")

    # ============================================
    # 内部方法
    # ============================================

    def _add_aggregate(self, state, trade):
        """增量添加聚合值"""
        if trade.amount_usd < LAYER1_MIN_USD:
            return
        if trade.is_buy:
            state.buy_count += 1
            state.buy_volume_usd += trade.amount_usd
        else:
            state.sell_count += 1
            state.sell_volume_usd += trade.amount_usd

    def _remove_aggregate(self, state, trade):
        """增量移除聚合值"""
        if trade.amount_usd < LAYER1_MIN_USD:
            return
        if trade.is_buy:
            state.buy_count = max(0, state.buy_count - 1)
            state.buy_volume_usd = max(0, state.buy_volume_usd - trade.amount_usd)
        else:
            state.sell_count = max(0, state.sell_count - 1)
            state.sell_volume_usd = max(0, state.sell_volume_usd - trade.amount_usd)

    def _compute_layer1(self, state) -> dict:
        """计算第一层指标"""
        mcap = state.latest_price * TOTAL_SUPPLY
        net_inflow = state.buy_volume_usd - state.sell_volume_usd

        # 独立人数需要遍历（maker集合在踢出时不好增量维护）
        buy_makers = set()
        sell_makers = set()
        for t in state.trades:
            if t.amount_usd >= LAYER1_MIN_USD:
                if t.is_buy:
                    buy_makers.add(t.maker)
                else:
                    sell_makers.add(t.maker)

        return {
            'mint': state.mint,
            'buy_count': state.buy_count,
            'sell_count': state.sell_count,
            'buy_user_count': len(buy_makers),
            'sell_user_count': len(sell_makers),
            'buy_volume_usd': round(state.buy_volume_usd, 2),
            'sell_volume_usd': round(state.sell_volume_usd, 2),
            'net_inflow': round(net_inflow, 2),
            'mcap': round(mcap, 2),
            'net_inflow_mcap_ratio': round(net_inflow / mcap * 100, 3) if mcap > 0 else 0,
            'price': state.latest_price,
            'trade_count_in_window': len(state.trades),
        }
