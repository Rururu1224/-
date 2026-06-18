# strategies/drop_4.py
import logging
from typing import List
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy
# 修正导入：只有 save_signal / send_signal_email
from strategies.signal_helper import save_signal, send_signal_email

logger = logging.getLogger(__name__)


class StrategyDrop4(BaseStrategy):
    name = "drop_4"

    async def run(self, exchange: str, symbol) -> bool:
        """
        策略四规则：
        1. 当前日线跌幅 <= -10%
        2. 前面三天之内存在一个跌幅 <=-10%
        3. 三天之内 至少有两个跌幅 <=-6%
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

        # 组装详情传给邮件
        detail_info = {
            "curr_open": today_open,
            "curr_close": today_close,
            "curr_drop": today_drop,
            "prev_3_day": day_data_list,
            "has_10drop_3d": drop_10_flag,
            "count_6drop_3d": count_drop6
        }
        # 获取实时价格
        price = await self.get_realtime_price(exchange, symbol)
        if price is None:
            price = today_close
        try:
            await save_signal(exchange, symbol, self.name, price)
            # 修正：调用 send_signal_email
            await send_signal_email(exchange, symbol, self.name, price, detail_info)
            logger.info(f"【{self.name}】触发 {exchange} {symbol} 当日跌幅{today_drop}%，满足3日下跌条件")
        except Exception as e:
            logger.error(f"{self.name} 信号/邮件发送失败 {exchange} {symbol}: {str(e)}", exc_info=True)
        return True