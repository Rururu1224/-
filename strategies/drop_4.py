# strategies/drop_4.py
import logging
from typing import List
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy
from strategies.signal_helper import save_signal, send_signal_email
# 新增数据库、sql查询导入
from database import AsyncSessionLocal, StrategySignal
from sqlalchemy import select
from core.store import store
logger = logging.getLogger(__name__)


class StrategyDrop4(BaseStrategy):
    name = "drop_4"

    async def analyze(self, exchange: str, symbol) -> bool:
        """
        策略四规则：
        1. 当前日线跌幅 <= -10%
        2. 前面三天之内存在一个跌幅 <=-10%
        3. 三天之内 至少有两个跌幅 <=-6%
        4. 当前价格小于上次满足条件时价格的98%
        """

        # 拉取最近10根日线，足够覆盖3天需求
        klines: List = await self.get_klines(exchange, symbol, timeframe="1d", limit=10)
        if len(klines) < 4:
            logger.warning(f"[{self.name}] {exchange} {symbol} 日线数据不足4根，跳过")
            return False

        # 当前当日K线（最新一根未收盘/实时更新）
        today_k = klines[0]



        today_open = float(today_k.open)
        today_close = float(today_k.close)
        today_drop = round(((today_close - today_open) / today_open) * 100, 2)

        # 条件1：今日跌幅 <= -10%
        if today_drop > -10:
            return False

        # 取今天之前3根历史日线（昨日、前天、大前天）
        prev_3 = klines[1:4]
        drop_10_flag = False  # 前3天有无 <=-10%
        count_drop6 = 0  # 前3天 <=-6% 计数
        day_data_list = []  # 保存每日数据用于邮件展示

        beijing_tz = timezone(timedelta(hours=8))
        for k in prev_3:
            o = float(k.open)
            c = float(k.close)
            d = round(((c - o) / o) * 100, 2)
            ts = k.timestamp.astimezone(beijing_tz).strftime("%Y-%m-%d")
            day_data_list.append({
                "date": ts,
                "open": o,
                "close": c,
                "drop_rate": d
            })
            if d <= -10:
                drop_10_flag = True
            if d <= -6:
                count_drop6 += 1

        # 条件2：前三天存在跌幅 <=-10%
        if not drop_10_flag:
            return False
        # 条件3：前三天至少两根 <=-6%
        if count_drop6 < 2:
            return False

        # ===== 新增条件4：当前价格 < 上次触发价格的98% =====
        # 获取实时价格
        current_price = await self.get_realtime_price(exchange, symbol)
        if current_price is None:
            current_price = today_close

        # 查询该标的上次触发策略四的信号价格
        last_signal_price = await self.get_last_signal_price(exchange, symbol, self.name)

        # 有历史信号校验阈值，无历史信号直接放行
        price_threshold = 0.0
        if last_signal_price is not None:
            price_threshold = round(last_signal_price * 0.98, 4)
            if current_price >= price_threshold:
                logger.info(
                    f"[{self.name}] {exchange} {symbol} 未满足价格条件：当前价格{current_price} >= 上次触发价格98%({price_threshold})"
                )
                return False

        # 组装详情，兜底None为0，邮件不会显示null
        detail_info = {
            "curr_open": today_open,
            "curr_close": today_close,
            "curr_drop": today_drop,
            "prev_3_day": day_data_list,
            "has_10drop_3d": drop_10_flag,
            "count_6drop_3d": count_drop6,
            "last_signal_price": last_signal_price if last_signal_price else 0.0,
            "current_price": current_price,
            "price_threshold": price_threshold
        }

        try:
            await save_signal(exchange, symbol, self.name, current_price)
            await send_signal_email(exchange, symbol, self.name, current_price, detail_info)



            logger.info(
                f"【{self.name}】触发 {exchange}  {symbol} 当日跌幅{today_drop}%，满足3日下跌条件，当前价{current_price} < 上次触发价98%({price_threshold})"
            )
        except Exception as e:
            logger.error(f"{self.name} 信号/邮件发送失败 {exchange} {symbol}: {str(e)}", exc_info=True)
        return True

    # 新增：查询历史信号价格方法（修正表名拼写错误）
    async def get_last_signal_price(self, exchange: str, symbol, strategy_name: str) -> float | None:
        """查询该币种该策略上一次触发的价格"""
        try:
            async with AsyncSessionLocal() as sess:
                stmt = select(StrategySignal.price).where(
                    StrategySignal.exchange == exchange,
                    StrategySignal.symbol == symbol,
                    StrategySignal.strategy_name == strategy_name
                ).order_by(StrategySignal.triggered_at.desc()).limit(1)
                res = await sess.execute(stmt)
                price = res.scalar_one_or_none()
                return float(price) if price else None
        except Exception as e:
            logger.error(f"[{self.name}] 查询{exchange} {symbol}历史信号失败: {str(e)}", exc_info=True)
            return None