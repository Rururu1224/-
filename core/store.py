# core/store.py
import logging
import time
from typing import Dict, Optional, Any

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
            # 🌟 补上这行：信号冷却时间记录 {"strategy_name:binance:BTC/USDT": timestamp}
            cls._instance._signal_cooldown: Dict[str, float] = {}
        return cls._instance

    # ---------------- 实时价格接口 ----------------
    def update_price(self, exchange: str, symbol: str, price_data: dict):
        key = f"{exchange}:{symbol}"
        self._realtime_prices[key] = price_data

    def get_price_info(self, exchange: str, symbol: str) -> Optional[dict]:
        return self._realtime_prices.get(f"{exchange}:{symbol}")

    def get_price(self, exchange: str, symbol: str) -> Optional[float]:
        info = self.get_price_info(exchange, symbol)
        return info["price"] if info else None

    # ---------------- K线缓存接口 ----------------
    def update_klines(self, exchange: str, symbol: str, timeframe: str, klines: list):
        key = f"{exchange}:{symbol}:{timeframe}"
        self._klines_cache[key] = klines

    def get_klines(self, exchange: str, symbol: str, timeframe: str) -> list:
        return self._klines_cache.get(f"{exchange}:{symbol}:{timeframe}", [])

    # ---------------- 🌟 补上下面两个冷却风控接口 ----------------
    def is_in_cooldown(self, strategy_name: str, exchange: str, symbol: str, cooldown_seconds: int = 300) -> bool:
        """判断策略信号是否处于冷却期（默认 300 秒 / 5 分钟）"""
        key = f"{strategy_name}:{exchange}:{symbol}"
        last_time = self._signal_cooldown.get(key)
        if last_time is None:
            return False

        # 当前时间与上次触发时间的差值
        return (time.time() - last_time) < cooldown_seconds

    def update_signal_time(self, strategy_name: str, exchange: str, symbol: str):
        """记录策略触发时间"""
        key = f"{strategy_name}:{exchange}:{symbol}"
        self._signal_cooldown[key] = time.time()


# 全局单例
store = DataStore()