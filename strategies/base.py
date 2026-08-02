# strategies/base.py
import logging
import time
from typing import List, Optional
import pandas as pd
from database import AsyncSessionLocal, KlineData, StrategySignal, RealtimePrice
from core.store import store
from sqlalchemy.future import select

logger = logging.getLogger(__name__)

def calc_virtual_drop(o, c, l):
    return (c - l) / o * 100 if o != 0 else 0

def calc_real_drop(o, c):
    return (c - o) / o * 100 if o != 0 else 0


class BaseStrategy:
    name: str = "base"
    cooldown_seconds: int = 600  # 默认同币种同策略 10 分钟冷却，防止频繁告警刷屏

    # ======================== 🌟 改造 1：从内存直接获取 K线 并统一降序排列 ========================
    async def get_klines(
        self, exchange: str, symbol: str, timeframe: str, limit: int = 100
    ) -> List[KlineData]:
        """原接口完全保留，但底层改为走内存 DataStore 快读，并统一保证 index 0 为最新 K 线"""
        raw_klines = store.get_klines(exchange, symbol, str(timeframe))
        if not raw_klines:
            return []

        # 1. 截取所需的最新 limit 条数据
        target_data = raw_klines[-limit:]

        # 🌟 2. 关键修复：按时间戳降序排列，保证 index 0 是【最新/今日】K线
        target_data = sorted(
            target_data,
            key=lambda x: x.get("timestamp") if isinstance(x, dict) else getattr(x, "timestamp"),
            reverse=True
        )

        # 3. 转为 KlineData 对象列表，保持与原先 ORM 返回格式兼容
        kline_objs = []
        for item in target_data:
            # 兼容 item 为 dict 或对象的情况
            if isinstance(item, dict):
                obj = KlineData(
                    exchange=item.get("exchange"),
                    symbol=item.get("symbol"),
                    timeframe=item.get("timeframe"),
                    timestamp=item.get("timestamp"),
                    open=item.get("open"),
                    high=item.get("high"),
                    low=item.get("low"),
                    close=item.get("close"),
                    change_percent=item.get("change_percent")
                )
            else:
                obj = item
            kline_objs.append(obj)

        return kline_objs

    # ======================== 🌟 改造 2：进阶拓展（获取 Pandas DataFrame） ========================
    async def get_klines_df(
        self, exchange: str, symbol: str, timeframe: str
    ) -> pd.DataFrame:
        """支持高效向量化计算的内存获取接口（同样做降序处理）"""
        df = store.get_klines_df(exchange, symbol, str(timeframe))
        if not df.empty and "timestamp" in df.columns:
            df = df.sort_values(by="timestamp", ascending=False).reset_index(drop=True)
        return df

    # ======================== 🌟 改造 3：从内存获取 20s 实时价格 ========================
    async def get_realtime_price(self, exchange: str, symbol: str) -> Optional[float]:
        """彻底抛弃数据库，耗时从 20ms 降低至 0ms"""
        return store.get_price(exchange, symbol)

    async def get_last_trigger_price(self, exchange: str, symbol: str) -> Optional[float]:
        """查询该币种在当前策略下上一次触发的价格"""
        try:
            async with AsyncSessionLocal() as sess:
                stmt = select(StrategySignal.price).where(
                    StrategySignal.exchange == exchange,
                    StrategySignal.symbol == symbol,
                    StrategySignal.strategy_name == self.name
                ).order_by(StrategySignal.triggered_at.desc()).limit(1)
                res = await sess.execute(stmt)
                price = res.scalar_one_or_none()
                return float(price) if price else None
        except Exception as e:
            logger.error(f"[{self.name}] 查询 {exchange} {symbol} 历史信号失败: {str(e)}", exc_info=True)
            return None

    # ======================== 🛡️ 改造 4：内置冷却锁机制（防刷屏） ========================
    def is_in_cooldown(self, exchange: str, symbol: str) -> bool:
        """检查该策略是否处于冷却阶段"""
        return store.is_in_cooldown(self.name, exchange, symbol, self.cooldown_seconds)

    def touch_cooldown(self, exchange: str, symbol: str):
        """刷新冷却记录"""
        store.update_signal_time(self.name, exchange, symbol)

    # ======================== 🚀 核心入口重写 ========================
    async def run(self, exchange: str, symbol: str) -> bool:
        """统一的策略运行入口（内置防刷屏校验）"""
        if self.is_in_cooldown(exchange, symbol):
            return False

        try:
            is_triggered = await self.analyze(exchange, symbol)
            if is_triggered:
                self.touch_cooldown(exchange, symbol)
                return True
        except Exception as e:
            logger.error(f"❌ 策略 [{self.name}] 分析异常 ({exchange} {symbol}): {str(e)}")

        return False

    async def analyze(self, exchange: str, symbol: str) -> bool:
        """子类覆写此方法编写核心逻辑"""
        raise NotImplementedError("子类必须实现 analyze() 方法")