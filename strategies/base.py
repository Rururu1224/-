from sqlalchemy.future import select
from sqlalchemy.exc import SQLAlchemyError
from database import AsyncSessionLocal, KlineData, StrategySignal, RealtimePrice # 📢 核心引入 RealtimePrice 模型
from datetime import datetime, timedelta
from typing import List, Optional, Union

def calc_virtual_drop(o, c, l):
    return (c - l) / o * 100 if o != 0 else 0

def calc_real_drop(o, c):
    return (c - o) / o * 100 if o != 0 else 0


class BaseStrategy:
    name: str = "base"

    async def get_klines(
        self, exchange: str, symbol: str, timeframe: str, limit: int = 100
    ) -> List[KlineData]:
        try:
            async with AsyncSessionLocal() as sess:
                res = await sess.execute(
                    select(KlineData)
                    .where(
                        KlineData.exchange == exchange,
                        KlineData.symbol == symbol,
                        KlineData.timeframe == str(timeframe)
                    )
                    .order_by(KlineData.timestamp.desc())
                    .limit(limit)
                )
                return res.scalars().all() or []
        except SQLAlchemyError as e:
            print(f"[DB ERROR] get_klines: {exchange} {symbol} {timeframe} - {str(e)}")
            return []
        except Exception as e:
            print(f"[UNK ERROR] get_klines: {str(e)}")
            return []

    # ======================== 📢 核心追加：获取20秒最新实时价格 ========================
    async def get_realtime_price(self, exchange: str, symbol: str) -> Optional[float]:
        """从 20s 实时数据表中获取该币种最新的一个报价"""
        try:
            async with AsyncSessionLocal() as sess:
                res = await sess.execute(
                    select(RealtimePrice.price)
                    .where(
                        RealtimePrice.exchange == exchange,
                        RealtimePrice.symbol == symbol
                    )
                    .order_by(RealtimePrice.timestamp.desc()) # 严格按时间倒序，拿最新的一条
                    .limit(1)
                )
                price = res.scalar_one_or_none()
                return float(price) if price is not None else None
        except Exception as e:
            print(f"[DB ERROR] get_realtime_price: {exchange} {symbol} - {str(e)}")
            return None

    async def get_last_trigger_price(
        self, exchange: str, symbol: str
    ) -> Optional[float]:
        try:
            async with AsyncSessionLocal() as sess:
                res = await sess.execute(
                    select(StrategySignal.price)
                    .where(
                        StrategySignal.exchange == exchange,
                        StrategySignal.symbol == symbol,
                        StrategySignal.strategy_name == self.name
                    )
                    .order_by(StrategySignal.triggered_at.desc())
                    .limit(1)
                )
                price = res.scalar_one_or_none()
                return float(price) if price is not None else None
        except SQLAlchemyError as e:
            print(f"[DB ERROR] get_last_trigger_price: {exchange} {symbol} - {str(e)}")
            return None
        except Exception as e:
            print(f"[UNK ERROR] get_last_trigger_price: {str(e)}")
            return None

    async def run(self, exchange: str, symbol: str) -> bool:
        raise NotImplementedError("策略必须实现 run() 方法")