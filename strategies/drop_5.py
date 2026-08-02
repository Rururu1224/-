# strategies/drop_5.py
import logging
from typing import List
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy, calc_virtual_drop, calc_real_drop

logger = logging.getLogger(__name__)
from core.store import store

class StrategyDrop5(BaseStrategy):
    name: str = "drop_5"

    async def analyze(self, exchange: str, symbol: str) -> bool:
        """
        策略五：20天内超跌触发策略
        条件：
        1. 当前B点（日线）为下跌状态
        2. B点前10天内至少有一个交易日跌幅≤-10%（记为A点，取最近的一个）
        3. B点前20天内跌幅≤-10%的天数最多3个
        4. B点价格 ≤ A点最低价的92%
        5. B点价格是最近20天内的最小值
        6. 当前价格 ≤ 上一次触发价格的98%
        """

        try:
            # 1. 获取日线K线数据（至少20天）
            day_klines: List = await self.get_klines(exchange, symbol, timeframe="1d", limit=20)
            if not day_klines or len(day_klines) < 20:
                logger.warning(f"{exchange} {symbol} 日线数据不足20天，无法执行策略五")
                return False

            # 定义北京时间时区
            beijing_tz = timezone(timedelta(hours=8))

            # ===== 条件1：当前B点（最新日线）为下跌状态 =====
            b_kline = day_klines[0]  # 最新的日线是B点
            b_open = float(b_kline.open)
            b_close = float(b_kline.close)
            b_low = float(b_kline.low)
            b_drop = calc_real_drop(b_open, b_close)  # 日线实际跌幅
            if b_drop >= 0:  # B点不是下跌
                return False

            # 获取B点时间
            b_time = b_kline.timestamp
            b_utc = b_time.replace(tzinfo=timezone.utc) if b_time.tzinfo is None else b_time
            b_time_str = b_utc.astimezone(beijing_tz).strftime("%m-%d %Y")

            # ===== 条件2：B点前10天内找最近的A点（跌幅≤-10%） =====
            a_kline = None
            a_low = 0.0
            a_drop = 0.0
            a_time_str = "无"
            drop_10_percent_days_10 = []  # B前10天内跌幅≤-10%的K线
            drop_10_percent_days_20 = []  # B前20天内跌幅≤-10%的K线

            # 遍历前20天日线（跳过最新的B点，从第1根开始）
            for idx, kline in enumerate(day_klines[1:20]):
                k_open = float(kline.open)
                k_close = float(kline.close)
                k_low = float(kline.low)
                k_drop = calc_real_drop(k_open, k_close)
                k_time = kline.timestamp
                k_utc = k_time.replace(tzinfo=timezone.utc) if k_time.tzinfo is None else k_time
                k_time_str = k_utc.astimezone(beijing_tz).strftime("%m-%d %Y")

                # 统计20天内跌幅≤-10%的天数
                if k_drop <= -10.0:
                    drop_10_percent_days_20.append({
                        "time": k_time_str,
                        "drop": round(k_drop, 2),
                        "low": k_low
                    })
                    # 统计前10天内的
                    if idx < 10:
                        drop_10_percent_days_10.append({
                            "time": k_time_str,
                            "drop": round(k_drop, 2),
                            "low": k_low
                        })

            # 条件2：前10天内至少有一个跌幅≤-10%
            if not drop_10_percent_days_10:
                return False

            # 取最近的一个作为A点
            a_point = drop_10_percent_days_10[0]
            a_low = a_point["low"]
            a_drop = a_point["drop"]
            a_time_str = a_point["time"]

            # ===== 条件3：20天内跌幅≤-10%的天数≤3 =====
            if len(drop_10_percent_days_20) > 3:
                logger.info(
                    f"{exchange} {symbol} 20天内跌幅≤-10%的天数为{len(drop_10_percent_days_20)}，超过3天，不满足条件")
                return False

            # ===== 条件4：B点价格 ≤ A点最低价的92% =====
            a_low_92 = round(a_low * 0.92, 4)
            # 获取当前实时价格（B点最新价格）
            current_price_b = await self.get_realtime_price(exchange, symbol)
            if current_price_b is None:
                return False
            if current_price_b > a_low_92:
                return False

            # ===== 条件5：B点价格是最近20天内的最小值 =====
            # 计算20天内的最低价
            min_20d_price = min(float(k.low) for k in day_klines[:20])
            if current_price_b > min_20d_price:
                return False

            # ===== 条件6：当前价格 ≤ 上一次触发价格的98% =====
            last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
            if last_trigger_price is not None:
                last_98_val = round(last_trigger_price * 0.98, 4)
                if current_price_b > last_98_val:
                    return False
            else:
                last_98_val = 0.0  # 无历史触发时跳过该校验

            # 组装策略详情
            strategy_details = {
                # B点信息
                "b_time_str": b_time_str,
                "b_open": round(b_open, 4),
                "b_close": round(b_close, 4),
                "b_drop": round(b_drop, 2),
                "b_low": round(b_low, 4),
                # A点信息
                "a_time_str": a_time_str,
                "a_low": round(a_low, 4),
                "a_drop": a_drop,
                "a_low_92": a_low_92,
                # 20天统计信息
                "drop_10_percent_days_20_count": len(drop_10_percent_days_20),
                "drop_10_percent_days_20_list": [f"{d['time']}(跌幅{d['drop']}%)" for d in drop_10_percent_days_20],
                # 价格校验
                "current_price_b": round(current_price_b, 4),
                "min_20d_price": round(min_20d_price, 4),
                "last_trigger_price": round(last_trigger_price, 4) if last_trigger_price else 0,
                "last_98_val": last_98_val
            }



            logger.info(f"🔥 策略五触发 {exchange} {symbol} 价格：{current_price_b}")



            try:
                from strategies.signal_helper import save_signal, send_signal_email
                await save_signal(exchange, symbol, self.name, current_price_b)
                await send_signal_email(exchange, symbol, self.name, current_price_b, strategy_details)
            except Exception as mail_err:
                logger.error(f"信号入库或邮件发送异常 {exchange} {symbol}: {str(mail_err)}", exc_info=True)
            return True

        except Exception as e:
            logger.error(f"策略五异常 {exchange} {symbol}: {e}", exc_info=True)
        return False