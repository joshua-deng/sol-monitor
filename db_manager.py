# -*- coding: utf-8 -*-
"""
数据库管理模块
- SQLite本地存储（主）
- ClickHouse远程查询（辅）
- 启动时从ClickHouse同步48小时数据到SQLite
"""

import sqlite3
import time
import asyncio
import logging
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)


class DBManager:
    """双数据库管理器：SQLite(本地) + ClickHouse(远程)"""

    def __init__(self, sqlite_path='trading_monitor.db'):
        self.sqlite_path = sqlite_path
        self.ch_config = {
            'host': '47.252.7.122',
            'port': 9000,
            'user': 'default',
            'password': 'ys123456',
            'database': 'solpump'
        }
        self._write_buffer = []
        self._last_flush_time = time.time()
        self._ch_client = None

    # ============================================
    # SQLite 初始化
    # ============================================

    def init_sqlite(self):
        """创建SQLite表和索引"""
        conn = sqlite3.connect(self.sqlite_path)
        conn.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA cache_size=-64000;

            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mint_address TEXT NOT NULL,
                trade_time REAL NOT NULL,
                method TEXT NOT NULL,
                maker TEXT NOT NULL,
                price REAL NOT NULL,
                amount_usd REAL DEFAULT 0,
                platform TEXT DEFAULT '',
                inserted_at REAL NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_trades_mint_time
                ON trades(mint_address, trade_time);
            CREATE INDEX IF NOT EXISTS idx_trades_maker_time
                ON trades(maker, trade_time);
            CREATE INDEX IF NOT EXISTS idx_trades_time
                ON trades(trade_time);

            CREATE TABLE IF NOT EXISTS alert_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mint_address TEXT NOT NULL,
                alert_time REAL NOT NULL,
                metrics_json TEXT,
                created_at REAL NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_alert_mint_time
                ON alert_history(mint_address, alert_time);

            CREATE TABLE IF NOT EXISTS sync_state (
                id INTEGER PRIMARY KEY DEFAULT 1,
                last_sync_time REAL,
                total_rows_synced INTEGER DEFAULT 0
            );
        """)
        conn.close()
        logger.info(f"SQLite初始化完成: {self.sqlite_path}")

    # ============================================
    # ClickHouse 连接
    # ============================================

    def _get_ch_client(self):
        """获取ClickHouse客户端（懒加载）"""
        if self._ch_client is None:
            from clickhouse_driver import Client as CHClient
            self._ch_client = CHClient(**self.ch_config)
        return self._ch_client

    # ============================================
    # ClickHouse → SQLite 同步
    # ============================================

    async def sync_from_clickhouse(self, hours=48):
        """从ClickHouse同步最近N小时的数据到SQLite"""
        ch = self._get_ch_client()

        end_time = time.time()
        start_time = end_time - hours * 3600

        # 检查SQLite已有数据，从断点继续
        conn = sqlite3.connect(self.sqlite_path)
        row = conn.execute(
            "SELECT COALESCE(MAX(trade_time), 0) FROM trades"
        ).fetchone()
        resume_from = max(row[0], start_time) if row and row[0] else start_time
        conn.close()

        logger.info(f"开始同步ClickHouse数据: {datetime.fromtimestamp(resume_from)} → {datetime.fromtimestamp(end_time)}")

        batch_size = 50000
        offset = 0
        total_synced = 0
        sync_start = time.time()

        while True:
            query = f"""
            SELECT
                mintAddress,
                toUnixTimestamp(trade_time) as ts,
                method,
                maker,
                price,
                buy_AmountInUSD,
                sell_AmountInUSD
            FROM solpump.pump_trade_data
            WHERE toUnixTimestamp(trade_time) >= {resume_from}
              AND toUnixTimestamp(trade_time) <= {end_time}
              AND (buy_AmountInUSD >= 1 OR sell_AmountInUSD >= 1)
            ORDER BY trade_time
            LIMIT {batch_size} OFFSET {offset}
            """

            rows = ch.execute(query)
            if not rows:
                break

            self._batch_insert_sqlite(rows)
            total_synced += len(rows)
            offset += batch_size

            logger.info(f"  已同步 {total_synced} 条 ({time.time() - sync_start:.0f}秒)")

            # 让出控制权给事件循环
            await asyncio.sleep(0.01)

        # 更新同步状态
        conn = sqlite3.connect(self.sqlite_path)
        conn.execute("""
            INSERT OR REPLACE INTO sync_state (id, last_sync_time, total_rows_synced)
            VALUES (1, ?, ?)
        """, (time.time(), total_synced))
        conn.commit()
        conn.close()

        elapsed = time.time() - sync_start
        logger.info(f"同步完成: {total_synced}条, 耗时{elapsed:.1f}秒")

    def sync_from_clickhouse_blocking(self, hours=48):
        """纯同步版本，用于在线程池中执行（不含await）"""
        ch = self._get_ch_client()

        end_time = time.time()
        start_time = end_time - hours * 3600

        conn = sqlite3.connect(self.sqlite_path)
        row = conn.execute(
            "SELECT COALESCE(MAX(trade_time), 0) FROM trades"
        ).fetchone()
        resume_from = max(row[0], start_time) if row and row[0] else start_time
        conn.close()

        logger.info(f"开始同步ClickHouse数据: {datetime.fromtimestamp(resume_from)} → {datetime.fromtimestamp(end_time)}")

        batch_size = 50000
        offset = 0
        total_synced = 0
        sync_start = time.time()

        while True:
            query = f"""
            SELECT
                mintAddress,
                toUnixTimestamp(trade_time) as ts,
                method,
                maker,
                price,
                buy_AmountInUSD,
                sell_AmountInUSD
            FROM solpump.pump_trade_data
            WHERE toUnixTimestamp(trade_time) >= {resume_from}
              AND toUnixTimestamp(trade_time) <= {end_time}
              AND (buy_AmountInUSD >= 1 OR sell_AmountInUSD >= 1)
            ORDER BY trade_time
            LIMIT {batch_size} OFFSET {offset}
            """

            rows = ch.execute(query)
            if not rows:
                break

            self._batch_insert_sqlite(rows)
            total_synced += len(rows)
            offset += batch_size

            logger.info(f"  已同步 {total_synced} 条 ({time.time() - sync_start:.0f}秒)")

            # 线程池中不需要await，直接用time.sleep让出CPU
            time.sleep(0.01)

        conn = sqlite3.connect(self.sqlite_path)
        conn.execute("""
            INSERT OR REPLACE INTO sync_state (id, last_sync_time, total_rows_synced)
            VALUES (1, ?, ?)
        """, (time.time(), total_synced))
        conn.commit()
        conn.close()

        elapsed = time.time() - sync_start
        logger.info(f"同步完成: {total_synced}条, 耗时{elapsed:.1f}秒")

    def _batch_insert_sqlite(self, rows):
        """批量写入SQLite"""
        now = time.time()
        conn = sqlite3.connect(self.sqlite_path)
        conn.executemany(
            """INSERT OR IGNORE INTO trades
               (mint_address, trade_time, method, maker, price, amount_usd, platform, inserted_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            [
                (
                    r[0],           # mint_address
                    r[1],           # trade_time (unix秒)
                    r[2],           # method
                    r[3],           # maker
                    r[4],           # price
                    r[5] if r[2] == 'buy' else r[6],  # amount_usd: 买用buy_AmountInUSD, 卖用sell_AmountInUSD
                    '',             # platform (ClickHouse表中无此字段)
                    now
                )
                for r in rows
            ]
        )
        conn.commit()
        conn.close()

    # ============================================
    # 实时写入（WebSocket数据）
    # ============================================

    def buffer_trade(self, mint, trade_time, method, maker, price, amount_usd, platform=''):
        """缓存一条交易，等批量flush"""
        self._write_buffer.append((
            mint, trade_time, method, maker, price, amount_usd, platform, time.time()
        ))

    async def flush_trades(self):
        """批量flush缓存的交易到SQLite"""
        if not self._write_buffer:
            return

        buf = self._write_buffer.copy()
        self._write_buffer.clear()
        self._last_flush_time = time.time()

        conn = sqlite3.connect(self.sqlite_path)
        conn.executemany(
            """INSERT INTO trades
               (mint_address, trade_time, method, maker, price, amount_usd, platform, inserted_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            buf
        )
        conn.commit()
        conn.close()

    def should_flush(self):
        """判断是否需要flush（100条或1秒）"""
        return (len(self._write_buffer) >= 100 or
                time.time() - self._last_flush_time > 1.0)

    # ============================================
    # 第三层查询：用户历史画像
    # ============================================

    def query_user_history_sqlite(self, makers, current_time):
        """
        从SQLite查询用户24h/48h历史
        返回: [(maker, buy_count_24h, sell_count_24h, avg_buy_48h), ...]
        """
        if not makers:
            return []

        placeholders = ','.join('?' * len(makers))
        t_24h = current_time - 24 * 3600
        t_48h = current_time - 48 * 3600

        conn = sqlite3.connect(self.sqlite_path)
        cursor = conn.execute(f"""
            SELECT
                maker,
                SUM(CASE WHEN method='buy' AND trade_time >= ? THEN 1 ELSE 0 END) as buy_24h,
                SUM(CASE WHEN method='sell' AND trade_time >= ? THEN 1 ELSE 0 END) as sell_24h,
                AVG(CASE WHEN method='buy' THEN amount_usd ELSE NULL END) as avg_buy_48h
            FROM trades
            WHERE maker IN ({placeholders})
              AND trade_time >= ?
            GROUP BY maker
        """, [t_24h, t_24h] + list(makers) + [t_48h])

        results = cursor.fetchall()
        conn.close()
        return results

    def query_user_history_clickhouse(self, makers, mint, current_time):
        """
        从ClickHouse查询用户跨平台历史（pump + raydium）
        当SQLite数据不足时使用
        """
        if not makers:
            return []

        ch = self._get_ch_client()
        end_str = datetime.fromtimestamp(current_time).strftime('%Y-%m-%d %H:%M:%S')
        makers_str = "','".join(makers)

        query = f"""
        SELECT maker, buy_24h, sell_24h, avg_buy_48h
        FROM (
            SELECT
                maker,
                COUNTIf(method='buy' AND trade_time >= toDateTime('{end_str}') - INTERVAL 24 HOUR) AS buy_24h,
                COUNTIf(method='sell' AND trade_time >= toDateTime('{end_str}') - INTERVAL 24 HOUR) AS sell_24h,
                avgIf(buy_AmountInUSD, method='buy') AS avg_buy_48h
            FROM (
                SELECT maker, method, buy_AmountInUSD, trade_time
                FROM pump.pump_trade_data
                WHERE maker IN ('{makers_str}')
                  AND trade_time >= toDateTime('{end_str}') - INTERVAL 48 HOUR
                UNION ALL
                SELECT maker, method, buy_AmountInUSD, trade_time
                FROM raydium.raydium_trade_data
                WHERE maker IN ('{makers_str}')
                  AND trade_time >= toDateTime('{end_str}') - INTERVAL 48 HOUR
            )
            GROUP BY maker
        )
        """
        try:
            return ch.execute(query)
        except Exception as e:
            logger.error(f"ClickHouse查询失败: {e}")
            return []

    def has_sufficient_data(self, maker, hours_needed=48):
        """检查SQLite中该用户是否有足够长的历史数据"""
        conn = sqlite3.connect(self.sqlite_path)
        row = conn.execute(
            "SELECT MIN(trade_time) FROM trades WHERE maker = ?",
            (maker,)
        ).fetchone()
        conn.close()

        if row and row[0]:
            data_age_hours = (time.time() - row[0]) / 3600
            return data_age_hours >= hours_needed
        return False

    # ============================================
    # 去重查询
    # ============================================

    def check_alert_cooldown(self, mint, cooldown_seconds):
        """检查该代币是否在冷却期内"""
        if cooldown_seconds is None:
            return False

        conn = sqlite3.connect(self.sqlite_path)
        row = conn.execute(
            "SELECT MAX(alert_time) FROM alert_history WHERE mint_address = ?",
            (mint,)
        ).fetchone()
        conn.close()

        if row and row[0]:
            return (time.time() - row[0]) < cooldown_seconds
        return False

    def record_alert(self, mint, metrics_json):
        """记录一条预警"""
        conn = sqlite3.connect(self.sqlite_path)
        conn.execute(
            """INSERT INTO alert_history (mint_address, alert_time, metrics_json, created_at)
               VALUES (?, ?, ?, ?)""",
            (mint, time.time(), metrics_json, time.time())
        )
        conn.commit()
        conn.close()

    # ============================================
    # 清理
    # ============================================

    def cleanup_old_data(self, keep_hours=72):
        """清理超过N小时的旧数据"""
        cutoff = time.time() - keep_hours * 3600
        conn = sqlite3.connect(self.sqlite_path)
        deleted = conn.execute(
            "DELETE FROM trades WHERE trade_time < ?", (cutoff,)
        ).rowcount
        conn.execute(
            "DELETE FROM alert_history WHERE alert_time < ?", (cutoff,)
        )
        conn.commit()
        conn.close()
        if deleted > 0:
            logger.info(f"清理旧数据: 删除{deleted}条交易记录")
