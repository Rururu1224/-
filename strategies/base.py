# strategies/base.py
import logging
from typing import List, Optional
from database import AsyncSessionLocal, KlineData, StrategySignal
from core.store import store
from sqlalchemy.future import select

logger = logging.getLogger(__name__)

def calc_virtual_drop(o: float, c: float, l: float) -> float:
    return (c - l) / o * 100 if o != 0 else 0

def calc_real_drop(o: float, c: float) -> float:
    return (c - o) / o * 100 if o != 0 else 0


class BaseStrategy:
    name: str = "base"
    cooldown_seconds: int = 600  # 默认同币种同策略 10 分钟冷却

    async def get_klines(
        self, exchange: str, symbol: str, timeframe: str, limit: int = 100
    ) -> List[KlineData]:
        """
        从 DataStore 获取 K 线。
        返回列表保证：Index 0 为最新/当前 K线，Index 1 为上一根 K线（降序排列）。
        """
        raw_klines = store.get_klines(exchange, symbol, str(timeframe))
        if not raw_klines:
            return []

        # 截取最新的 limit 条，并降序排列 (最新在最前)
        target_data = raw_klines[-limit:]
        target_data = sorted(
            target_data,
            key=lambda x: x.get("timestamp") if isinstance(x, dict) else getattr(x, "timestamp"),
            reverse=True
        )

        kline_objs = []
        for item in target_data:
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

    async def get_realtime_price(self, exchange: str, symbol: str) -> Optional[float]:
        """直接从内存 DataStore 读价格"""
        return store.get_price(exchange, symbol)

    async def get_last_trigger_price(self, exchange: str, symbol: str) -> Optional[float]:
        """
        优先从内存 DataStore 读上次触发价，如果系统刚重启内存为空，则回退查询一次数据库并写入内存。
        """
        mem_price = store.get_last_signal_price(self.name, exchange, symbol)
        if mem_price is not None:
            return mem_price

        # 内存缺失，兜底查一次 DB 预热
        try:
            async with AsyncSessionLocal() as sess:
                stmt = select(StrategySignal.price).where(
                    StrategySignal.exchange == exchange,
                    StrategySignal.symbol == symbol,
                    StrategySignal.strategy_name == self.name
                ).order_by(StrategySignal.triggered_at.desc()).limit(1)
                res = await sess.execute(stmt)
                price = res.scalar_one_or_none()
                if price is not None:
                    p_val = float(price)
                    store.set_last_signal_price(self.name, exchange, symbol, p_val)
                    return p_val
        except Exception as e:
            logger.error(f"[{self.name}] 查询 {exchange} {symbol} DB 历史信号失败: {e}")
        return None

    def is_in_cooldown(self, exchange: str, symbol: str) -> bool:
        return store.is_in_cooldown(self.name, exchange, symbol, self.cooldown_seconds)

    def touch_cooldown(self, exchange: str, symbol: str):
        store.update_signal_time(self.name, exchange, symbol)

    async def run(self, exchange: str, symbol: str) -> bool:
        if self.is_in_cooldown(exchange, symbol):
            return False

        try:
            is_triggered = await self.analyze(exchange, symbol)
            if is_triggered:
                self.touch_cooldown(exchange, symbol)
                return True
        except Exception as e:
            logger.error(f"❌ 策略 [{self.name}] 分析异常 ({exchange} {symbol}): {str(e)}", exc_info=True)

        return False

    async def analyze(self, exchange: str, symbol: str) -> bool:
        raise NotImplementedError("子类必须实现 analyze() 方法")