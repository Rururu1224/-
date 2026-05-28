# 找 “跌得极深、超跌、处于低位、越来越低” 的币
from .base import BaseStrategy
from .signal_helper import save_signal,send_signal_email
from sqlalchemy import func,select
from database import AsyncSessionLocal,KlineData
from datetime import datetime, timedelta


class StrategyHH457(BaseStrategy):
    name = 'hh457'

    async def run(self,exchange:str,symbol:str)->bool:
        klines = await self.get_klines(exchange,symbol,45)
        if len(klines)<7:
            return False

        curr_price = float(klines[0].close)

        async with AsyncSessionLocal() as sess:
            high45_result = await sess.execute(
                select(func.max(KlineData.high)).where(
                    KlineData.exchange == exchange,
                    KlineData.symbol == symbol,
                    KlineData.timestamp >= datetime.utcnow() - timedelta(days=45)
                )
            )
            high45 = float(high45_result.scalar() or 0)

            low7_result = await sess.execute(
                select(func.min(KlineData.low)).where(
                    KlineData.exchange == exchange,
                    KlineData.symbol == symbol,
                    KlineData.timestamp >= datetime.utcnow() - timedelta(days=7)
                )
            )
            low7 = float(low7_result.scalar() or 0)

        last_price = await self.get_last_trigger_price(exchange,symbol)
        if last_price is not None:
            last_price = float(last_price)
            ratio = 0.98 if exchange == 'binance' else 0.96
            if curr_price >= last_price * ratio:
                return False


        cond1 = curr_price<=high45 * 0.5
        cond4 = curr_price<=low7

        if cond1 and cond4:
            await save_signal(exchange,symbol,self.name,curr_price),
            await send_signal_email(exchange,symbol,self.name,curr_price)
            return True

        return False

