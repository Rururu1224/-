# core/store.py
import logging
import time
from typing import Dict, Optional, Any

from event_bus import event_bus

logger = logging.getLogger(__name__)


class DataStore:
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(DataStore, cls).__new__(cls)
            # 实时价格：{"binance:BTC/USDT": {"price": 65000.0, "timestamp": ...}}
            cls._instance._realtime_prices: Dict[str, dict] = {}
            # K线内存缓存：{"binance:BTC/USDT:1h": [kline_list...]}
            cls._instance._klines_cache: Dict[str, list] = {}
            # 信号冷却时间记录 {"strategy_name:binance:BTC/USDT": timestamp}
            cls._instance._signal_cooldown: Dict[str, float] = {}
            # 上次触发价格缓存 {"strategy_name:binance:BTC/USDT": price}
            cls._instance._last_signal_prices: Dict[str, float] = {}
        return cls._instance

    # ---------------- 实时价格接口 (事件驱动) ----------------
    async def update_price(self, exchange: str, symbol: str, price_data: dict):
        """更新内存价格，并抛出 price.updated 事件"""
        key = f"{exchange}:{symbol}"
        self._realtime_prices[key] = price_data

        # 🌟 数据存入内存后，直接向事件总线广播
        await event_bus.publish("price.updated", {
            "exchange": exchange,
            "symbol": symbol,
            "price_data": price_data
        })

    def get_price(self, exchange: str, symbol: str) -> Optional[float]:
        info = self._realtime_prices.get(f"{exchange}:{symbol}")
        return info["price"] if info else None

    # ---------------- K线缓存接口 (保证升序存储 + 事件驱动) ----------------
    async def update_klines(self, exchange: str, symbol: str, timeframe: str, klines: list):
        """更新内存 K 线（保持时间戳升序），并抛出 kline.updated 事件"""
        key = f"{exchange}:{symbol}:{timeframe}"
        # 写入前按时间戳升序排序，保证内存中永远是标准的时间序列 [旧 -> 新]
        sorted_klines = sorted(
            klines,
            key=lambda x: x.get("timestamp") if isinstance(x, dict) else getattr(x, "timestamp")
        )
        self._klines_cache[key] = sorted_klines

        # 🌟 广播 K线更新事件（可供后续拓展或指标计算器监听）
        await event_bus.publish("kline.updated", {
            "exchange": exchange,
            "symbol": symbol,
            "timeframe": timeframe,
            "klines": sorted_klines
        })

    def get_klines(self, exchange: str, symbol: str, timeframe: str) -> list:
        return self._klines_cache.get(f"{exchange}:{symbol}:{timeframe}", [])

    # ---------------- 冷却风控接口 ----------------
    def is_in_cooldown(self, strategy_name: str, exchange: str, symbol: str, cooldown_seconds: int = 300) -> bool:
        key = f"{strategy_name}:{exchange}:{symbol}"
        last_time = self._signal_cooldown.get(key)
        if last_time is None:
            return False
        return (time.time() - last_time) < cooldown_seconds

    def update_signal_time(self, strategy_name: str, exchange: str, symbol: str):
        key = f"{strategy_name}:{exchange}:{symbol}"
        self._signal_cooldown[key] = time.time()

    # ---------------- 历史触发价格内存缓存接口 ----------------
    def get_last_signal_price(self, strategy_name: str, exchange: str, symbol: str) -> Optional[float]:
        key = f"{strategy_name}:{exchange}:{symbol}"
        return self._last_signal_prices.get(key)

    def set_last_signal_price(self, strategy_name: str, exchange: str, symbol: str, price: float):
        key = f"{strategy_name}:{exchange}:{symbol}"
        self._last_signal_prices[key] = price

    # ---------------- 🌟 增：币种下架内存数据清理接口 ----------------
    def remove_symbol_data(self, exchange: str, symbol: str):
        """下架时清理内存中的所有相关缓存（实时价格、K线、信号风控）"""
        target_key = f"{exchange}:{symbol}"

        # 1. 清理实时价格
        self._realtime_prices.pop(target_key, None)

        # 2. 清理各周期 K线
        for tf in ["1m", "5m", "15m", "1h", "4h", "1d"]:
            self._klines_cache.pop(f"{target_key}:{tf}", None)

        # 3. 动态模糊清理冷却时间和历史触发价记录
        suffix = f":{target_key}"
        for dict_ref in [self._signal_cooldown, self._last_signal_prices]:
            keys_to_delete = [k for k in dict_ref.keys() if k.endswith(suffix)]
            for k in keys_to_delete:
                dict_ref.pop(k, None)

        logger.info(f"🗑️ DataStore: 已成功从内存中彻底擦除下架币种缓存 -> {target_key}")


# 全局单例
store = DataStore()