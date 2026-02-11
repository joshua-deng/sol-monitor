# -*- coding: utf-8 -*-
"""
交易数据接收模块
- WebSocket连接1Keeper，接收实时交易
- 数据同时写入内存（滑动窗口）和SQLite（持久化）
- 心跳保活 + 指数退避重连
"""

import asyncio
import json
import time
import logging
from dataclasses import dataclass

from websockets.asyncio.client import connect

logger = logging.getLogger(__name__)

WS_URI = "wss://ws.1keeper.com/wsf?uid=A6rU2sL8XfP4Zt75"
MIN_TRADE_USD = 1.0


@dataclass
class TradeRecord:
    """单笔交易记录"""
    mint: str
    timestamp: float        # Unix秒
    price: float
    amount_usd: float
    is_buy: bool
    maker: str
    platform: str


class TradeIngestor:
    """WebSocket数据接收器"""

    def __init__(self, db_manager, sliding_window, macd_confirmer):
        self.db = db_manager
        self.window = sliding_window
        self.macd = macd_confirmer

        # 回调：预警触发时调用
        self.on_alert_callback = None

        # 回调：新币创建时调用
        self.on_new_token_callback = None

        # 平台过滤（空列表=不过滤，接受所有平台）
        self.platform_filter = ['pumpfun', 'bags', 'bonk']

        # 价格缓存（用于异常过滤）
        self.latest_prices = {}

        # 平台统计（用于前端展示有哪些平台）
        self.platform_counts = {}

        # 新币缓存
        self.new_tokens = {}  # mint_address → {symbol, name, platform, create_time}

        # 首次交易时间追踪 {mint: first_trade_timestamp}
        self.first_trade_time = {}

        # 状态
        self.status = 'disconnected'
        self.last_data_time = 0
        self.trade_count = 0
        self.new_token_count = 0

    async def start(self):
        """启动WebSocket连接（自动重连）"""
        reconnect_delay = 1
        max_delay = 30

        while True:
            try:
                self.status = 'connecting'
                logger.info(f"正在连接WebSocket: {WS_URI}")

                async with connect(
                    WS_URI,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5
                ) as ws:
                    self.status = 'connected'
                    reconnect_delay = 1
                    self.last_data_time = time.time()
                    logger.info("WebSocket连接成功")

                    # 先发ping再订阅（和V2保持一致）
                    await ws.send("ping")
                    await ws.send(json.dumps({"op": "sub", "topic": "j:newtoken-all"}))
                    await ws.send(json.dumps({"op": "sub", "topic": "j:trades-all"}))
                    logger.info("已订阅 j:newtoken-all + j:trades-all")

                    # 用wait_for循环接收（和V2保持一致，不用async for）
                    while True:
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=1.0)
                            self.last_data_time = time.time()
                            await self._on_message(msg)
                        except asyncio.TimeoutError:
                            # 1秒超时正常，检查是否需要flush SQLite
                            if self.db.should_flush():
                                await self.db.flush_trades()
                            # 检查心跳
                            if time.time() - self.last_data_time > 30:
                                logger.warning("30秒无数据，主动断开重连")
                                await ws.close()
                                break

            except Exception as e:
                self.status = 'disconnected'
                logger.warning(f"WebSocket断开: {e}, {reconnect_delay}秒后重连")
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_delay)

    async def _on_message(self, raw_msg):
        """处理WebSocket消息"""
        if raw_msg == 'pong':
            return

        try:
            msg = json.loads(raw_msg)
        except json.JSONDecodeError:
            return

        topic = msg.get('topic', '')
        data = msg.get('data', {})

        # 每5000条消息打印一次统计
        self._msg_count = getattr(self, '_msg_count', 0) + 1
        if self._msg_count % 5000 == 0:
            logger.info(f"消息统计: 收到{self._msg_count}条, 交易={self.trade_count}, 新币={self.new_token_count}")
        self.last_data_time = time.time()

        if topic == 'j:newtoken-all':
            self._on_new_token(data)
            return

        if topic != 'j:trades-all':
            return

        # 解析交易
        trade = self._parse_trade(data)
        if trade is None:
            return

        self.trade_count += 1

        # 1. 写入内存滑动窗口 + 获取第一层指标
        layer1_metrics = self.window.on_trade(trade)

        # 2. 更新3分钟K线（MACD用）
        self.macd.on_trade(trade.mint, trade.timestamp, trade.price, trade.amount_usd)

        # 3. 缓存到SQLite写队列
        method_str = 'buy' if trade.is_buy else 'sell'
        self.db.buffer_trade(
            trade.mint, trade.timestamp, method_str,
            trade.maker, trade.price, trade.amount_usd, trade.platform
        )

        # 4. 批量flush SQLite
        if self.db.should_flush():
            await self.db.flush_trades()

        # 5. 回调预警检查
        if self.on_alert_callback and layer1_metrics:
            await self.on_alert_callback(trade.mint, layer1_metrics, trade)

    def _parse_trade(self, data):
        """解析WebSocket数据为TradeRecord

        1Keeper API字段:
            ca      = 代币地址(mint)
            from    = 交易者地址(maker)  [旧版字段名: maker]
            price   = 价格
            amt     = USD金额
            time    = 微秒时间戳
            pad     = 平台(pumpfun/pumpswap/dbc/meteora/raydium/bags...)
            s       = 方向(1=买, 2=卖)   [旧版字段名: method]
            symbol  = 代币符号
            name    = 代币名称
        """
        try:
            mint = data.get('ca', '')
            price = float(data.get('price', 0))
            amount = float(data.get('amt', 0))
            ts = data.get('time', 0) / 1_000_000  # 微秒→秒
            platform = data.get('pad', '')
            # 兼容新旧API：新API用'from'，旧API用'maker'
            maker = data.get('from', '') or data.get('maker', '')
            # 兼容新旧API：新API用's'(1=buy,2=sell)，旧API用'method'
            side = data.get('s', 0)
            method = data.get('method', '')
        except (ValueError, TypeError):
            return None

        # 平台过滤（如果设置了过滤列表才过滤）
        if self.platform_filter and platform not in self.platform_filter:
            return None

        # 统计平台分布
        self.platform_counts[platform] = self.platform_counts.get(platform, 0) + 1

        # 基本有效性
        if price <= 0 or amount < MIN_TRADE_USD or not mint or not maker:
            return None

        # 价格异常过滤
        if mint in self.latest_prices:
            last_price = self.latest_prices[mint]
            if last_price > 0 and amount < 10000:
                ratio = price / last_price
                if ratio > 50 or ratio < 0.02:
                    return None

        self.latest_prices[mint] = price

        # 判断买卖方向：优先用数字side字段，其次用旧的method字段
        if side:
            is_buy = (side == 1)  # 1=买, 2=卖
        elif method:
            is_buy = 'buy' in method.lower()
        else:
            is_buy = True  # 默认买

        # 记录首次交易时间
        if mint not in self.first_trade_time:
            self.first_trade_time[mint] = time.time()

        # 缓存代币名称（从交易数据中获取symbol/name）
        symbol = data.get('symbol', '')
        name = data.get('name', '')
        if symbol and mint not in self.new_tokens:
            self.new_tokens[mint] = {
                'address': mint,
                'symbol': symbol,
                'name': name,
                'platform': platform,
                'create_time': 0,
                'received_at': ts,
            }

        return TradeRecord(
            mint=mint,
            timestamp=ts,
            price=price,
            amount_usd=amount,
            is_buy=is_buy,
            maker=maker,
            platform=platform
        )

    def _on_new_token(self, data):
        """处理新币创建事件"""
        try:
            address = str(data.get('address', ''))
            symbol = str(data.get('symbol', ''))
            name = str(data.get('name', ''))
            # 新币事件的平台字段：尝试 pad、platform 等可能的字段名
            platform = str(data.get('pad', '') or data.get('platform', '') or '')
            create_at = int(data.get('create_at', 0))

            if not address:
                return

            # 新币事件不做严格平台过滤
            # （新币事件的pad字段可能为空或与交易事件不同）
            # 新币列表用于token安全判断(is_token_safe)，应尽量收录

            self.new_token_count += 1
            token_info = {
                'address': address,
                'symbol': symbol,
                'name': name,
                'platform': platform,
                'create_time': create_at,
                'received_at': time.time(),
            }
            self.new_tokens[address] = token_info

            # 回调通知
            if self.on_new_token_callback:
                self.on_new_token_callback(token_info)

            if self.new_token_count <= 5:
                # 前5个新币打印完整数据，方便调试字段名
                logger.info(f"新币[{self.new_token_count}]: {symbol} ({address[:16]}...) [{platform}] data_keys={list(data.keys())}")
            else:
                logger.debug(f"新币: {symbol} ({address[:16]}...) [{platform}]")

        except Exception as e:
            logger.error(f"解析新币数据失败: {e}")

    def get_token_info(self, mint):
        """获取新币信息（symbol/name等）"""
        return self.new_tokens.get(mint)

    def is_token_safe(self, mint):
        """判断代币是否安全（可以提醒）
        安全条件（满足其一即可）：
        1. 是新币（通过 j:newtoken-all 事件接收到，create_time > 0）
        2. 本次启动后1小时内有过交易记录（首次交易距现在<1小时）
        不安全：非新币且超过1小时没交易 → 可能是加池子的老币，有撤池子风险
        """
        token_info = self.new_tokens.get(mint)
        if token_info and token_info.get('create_time', 0) > 0:
            return True  # 是新币

        first_time = self.first_trade_time.get(mint)
        if first_time and (time.time() - first_time) < 3600:
            return True  # 1小时内有交易

        return False
