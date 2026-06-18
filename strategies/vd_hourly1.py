# strategies/vd_hourly1.py
# strategies/vd_hourly1.py
import logging
from typing import List
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy, calc_virtual_drop, calc_real_drop
from strategies.signal_helper import save_signal, send_signal_email

logger = logging.getLogger(__name__)


class VdHourlyStrategy(BaseStrategy):
    name: str = "vd_hourly"

    async def run(self, exchange: str, symbol: str) -> bool:
        """
        策略一：严格匹配手绘A→E→B时序下跌形态
        时序：A(最早) → E(中间) → B(当前最新)
        新增条件：
        - A时刻之前两天内每日的涨幅没有超过10%（涨跌幅数值）
        - 或 A时刻之前四天之内没有涨幅超过20%（每日涨跌幅数值）
        """
        try:
            # 定义北京时间（UTC+8）时区
            beijing_tz = timezone(timedelta(hours=8))

            # 1. 获取当前B实时价格
            current_price_b = await self.get_realtime_price(exchange, symbol)
            if current_price_b is None:
                return False

            # 2. 获取1h级别K线
            klines: List = await self.get_klines(exchange, symbol, timeframe="1h", limit=40)
            if not klines or len(klines) < 30:
                return False

            # 条件：B的价格小于等于最近四个小时的最低价
            # 排除当前正在变动的 klines[0]，取前 4 根已收盘的 K 线最低价
            lowest_4h = min(float(k.low) for k in klines[1:5])
            if current_price_b > lowest_4h:
                return False

            # 防重复触发校验
            last = await self.get_last_trigger_price(exchange, symbol)
            last_98_val = round(last * 0.98, 4) if last else 0
            if last is not None and current_price_b > last_98_val:
                return False

            # 3. 寻找满足条件的 E 点
            found_e = False
            e_idx = -1
            e_drop_val = 0.0
            e_close_val = 0.0
            e_time_str = "无"  # 提前初始化

            max_e = min(6, len(klines) - 1)
            for lookback_e in range(1, max_e + 1):
                E = klines[lookback_e]
                e_open = float(E.open)
                e_close = float(E.close)

                # AE都是下跌的（开盘价 > 收盘价）
                if e_open <= e_close:
                    continue

                # ⚡ 核心修改：由虚降改为计算【E的实际跌幅】 ⚡
                # base.py 中的 calc_real_drop 返回负数，加负号转为正的跌幅百分比
                drop_e = -calc_real_drop(e_open, e_close)

                # 判断 E的跌幅 >= 2%
                if drop_e >= 2.0:
                    found_e = True
                    e_idx = lookback_e
                    e_drop_val = round(drop_e, 2)
                    e_close_val = round(e_close, 4)

                    # 将 E 点时间转换为北京时间
                    if hasattr(E, 'timestamp') and isinstance(E.timestamp, datetime):
                        e_utc = E.timestamp.replace(tzinfo=timezone.utc) if E.timestamp.tzinfo is None else E.timestamp
                        e_time_str = e_utc.astimezone(beijing_tz).strftime("%m-%d %H:%M")
                    else:
                        e_time_str = str(getattr(E, 'timestamp', '未知'))
                    break

            if not found_e:
                return False

            # ======================== 新增：获取日线K线（用于A点的涨幅校验） ========================
            # 获取A点校验所需的日线数据（至少4天）
            day_klines: List = await self.get_klines(exchange, symbol, timeframe="1d", limit=10)
            if not day_klines or len(day_klines) < 4:
                logger.warning(f"{exchange} {symbol} 日线数据不足，无法校验A点前置涨幅条件")
                return False

            # 4. 遍历 A 点
            max_a = min(24, len(klines) - 1)
            for lookback_a in range(e_idx + 1, max_a + 1):
                A = klines[lookback_a]
                a_open = float(A.open)
                a_low = float(A.low)
                a_close = float(A.close)
                a_time = A.timestamp
                b_time = klines[0].timestamp
                a_b_hour_diff = round((b_time - a_time).total_seconds() / 3600, 2)

                # AE都是下跌的（开盘价 > 收盘价）
                if a_open <= a_close:
                    continue

                # A的虚降 >= 1.4%
                drop_a = calc_virtual_drop(a_open,a_close, a_low)
                if drop_a < 1.4:
                    continue

                # B <= A最低价的97%
                a_low_97 = round(a_low * 0.97, 4)
                if current_price_b > a_low_97:
                    continue

                # E的收盘价小于等于A的收盘价
                if e_close_val > a_close:
                    continue

                # ======================== 新增：A点前置涨幅条件校验 ========================
                # 转换A点时间为UTC（用于匹配日线周期）
                a_utc = a_time.replace(tzinfo=timezone.utc) if a_time.tzinfo is None else a_time
                # 计算A时刻前2天/前4天的时间节点
                two_days_before_a = a_utc - timedelta(days=2)
                four_days_before_a = a_utc - timedelta(days=4)

                # 初始化校验标记
                two_days_over_10 = False  # A前2天内是否有日线涨幅>10%
                four_days_over_20 = False  # A前4天内是否有日线涨幅>20%

                # 遍历日线数据，校验涨跌幅
                for day_k in day_klines:
                    day_time = day_k.timestamp.replace(tzinfo=timezone.utc) if day_k.timestamp.tzinfo is None else day_k.timestamp
                    # 只校验A时刻之前的日线
                    if day_time >= a_utc:
                        continue

                    # 计算日线涨跌幅（百分比，保留2位）
                    day_change = round(calc_real_drop(float(day_k.open), float(day_k.close)), 2)
                    day_abs_change = abs(day_change)  # 取涨跌幅的绝对值

                    # 校验1：A前2天内是否有涨幅>10%
                    if day_time >= two_days_before_a and day_abs_change > 10.0:
                        two_days_over_10 = True
                    # 校验2：A前4天内是否有涨幅>20%
                    if day_time >= four_days_before_a and day_abs_change > 20.0:
                        four_days_over_20 = True

                # 核心条件：A前2天无涨幅超10%  OR  A前4天无涨幅超20%（满足其一即可）
                if two_days_over_10 and four_days_over_20:
                    logger.info(f"{exchange} {symbol} A点({a_utc.astimezone(beijing_tz).strftime('%m-%d %H:%M')}) "
                                f"前2天有涨幅>10% 且 前4天有涨幅>20%，不满足新增条件，跳过")
                    continue

                # 将 A 点时间转换为北京时间
                if isinstance(a_time, datetime):
                    a_utc = a_time.replace(tzinfo=timezone.utc) if a_time.tzinfo is None else a_time
                    a_time_str = a_utc.astimezone(beijing_tz).strftime("%m-%d %H:%M")
                else:
                    a_time_str = str(a_time)

                # ========== 收集指标：这里的 Key 完美对齐您的 signal_helper.py ==========
                strategy_details = {
                    "a_time_str": a_time_str,  # 传入已转换为北京时间的字符串
                    "e_time_str": e_time_str,  # 传入已转换为北京时间的字符串
                    "drop_a": round(drop_a, 2),
                    "a_low": round(a_low, 4),
                    "a_low_97": a_low_97,
                    "current_price_b": round(current_price_b, 4),
                    "lowest_4h": round(lowest_4h, 4),
                    "e_drop": e_drop_val,  # 此时传入的已是精准的实体跌幅
                    "e_close": e_close_val,
                    "a_close": round(a_close, 4),
                    "a_b_hours_diff": a_b_hour_diff,
                    "last_trigger_price": round(last, 4) if last else 0,
                    "last_trigger_98": last_98_val,
                    # 新增：把A点前置涨幅校验结果加入详情
                    "two_days_over_10": two_days_over_10,
                    "four_days_over_20": four_days_over_20
                }
                # =====================================================================

                logger.info(f"🔥 1小时策略触发（A-E-B时序完美匹配）{exchange} {symbol} 价格：{current_price_b}")
                try:
                    await save_signal(exchange, symbol, self.name, current_price_b)
                    await send_signal_email(exchange, symbol, self.name, current_price_b, strategy_details)
                except Exception as mail_err:
                    logger.error(f"信号入库或邮件发送异常 {exchange} {symbol}: {str(mail_err)}", exc_info=True)
                return True

        except Exception as e:
            logger.error(f"策略异常 {exchange} {symbol}: {e}", exc_info=True)
        return False