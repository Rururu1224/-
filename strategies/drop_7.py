import logging
from typing import List
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy, calc_real_drop
from strategies.signal_helper import save_signal, send_signal_email
from core.store import store
logger = logging.getLogger(__name__)


class Strategy7(BaseStrategy):
    name: str = "drop_7"

    async def analyze(self, exchange: str, symbol: str) -> bool:
        """
        策略七：（以一小时为单位）
        - 当前为 D，D 小于等于最近 20 小时最小值
        - A的收盘价 > B的收盘价 > C的收盘价
        - A、B、C 的跌幅都 <= -2%（即下挫幅度 >= 2%）
        - 时间顺序：A 在 B 之前，B 在 C 之前，C 在 D 之前 (A > B > C > D)
        - A 与当前时刻相差不超过 20 小时
        - B 与当前时刻相差不超过 18 小时
        - C 与当前时刻相差不超过 16 小时
        - A 与 B 之间存在至少一个涨幅 >= 0.4%
        - B 与 C 之间存在至少一个涨幅 >= 0.4%
        - 当前满足条件的价格小于等于上一次满足条件的 98%
        """



        try:
            beijing_tz = timezone(timedelta(hours=8))

            # 1. 获取当前 D 的实时价格
            current_price_d = await self.get_realtime_price(exchange, symbol)
            if current_price_d is None:
                return False

            # 2. 获取 1h 级别 K 线（倒序排列：klines[0] 为最新/前1h K线）
            klines: List = await self.get_klines(exchange, symbol, timeframe="1h", limit=40)
            if not klines or len(klines) < 22:
                return False

            # 3. 条件：D 小于等于最近 20 小时的最小值（比对 klines[0:20] 的最低价 low）
            min_20h_price = min(float(k.low) for k in klines[:20])
            if current_price_d > min_20h_price:
                return False

            # 4. 防重复触发校验：当前满足条件的价格 <= 上一次满足条件的 98%
            last = await self.get_last_trigger_price(exchange, symbol)
            last_98_val = round(last * 0.98, 6) if last else 0
            if last is not None and current_price_d > last_98_val:
                return False

            # 5. 遍历寻找符合时序、收盘价递减与涨跌条件的 A, B, C 点
            max_a = min(20, len(klines) - 1)
            found_match = False

            for a_idx in range(3, max_a + 1):
                A = klines[a_idx]
                a_open, a_close = float(A.open), float(A.close)
                a_drop = calc_real_drop(a_open, a_close)
                if a_drop > -2.0:  # A 跌幅 <= -2%
                    continue

                for b_idx in range(2, a_idx):
                    if b_idx > 18:  # B 与当前相差不超过 18 小时
                        continue

                    B = klines[b_idx]
                    b_open, b_close = float(B.open), float(B.close)

                    # 💥 新增条件校验：A的收盘价 > B的收盘价
                    if a_close <= b_close:
                        continue

                    b_drop = calc_real_drop(b_open, b_close)
                    if b_drop > -2.0:  # B 跌幅 <= -2%
                        continue

                    # 校验 A 与 B 之间是否存在至少一个涨幅 >= 0.4% 的 K 线
                    has_rise_ab = False
                    for idx in range(b_idx + 1, a_idx):
                        k_item = klines[idx]
                        k_open, k_close = float(k_item.open), float(k_item.close)
                        if calc_real_drop(k_open, k_close) >= 0.4:
                            has_rise_ab = True
                            break
                    if not has_rise_ab:
                        continue

                    for c_idx in range(1, b_idx):
                        if c_idx > 16:  # C 与当前相差不超过 16 小时
                            continue

                        C = klines[c_idx]
                        c_open, c_close = float(C.open), float(C.close)

                        # 💥 新增条件校验：B的收盘价 > C的收盘价
                        if b_close <= c_close:
                            continue

                        c_drop = calc_real_drop(c_open, c_close)
                        if c_drop > -2.0:  # C 跌幅 <= -2%
                            continue

                        # 校验 B 与 C 之间是否存在至少一个涨幅 >= 0.4% 的 K 线
                        has_rise_bc = False
                        for idx in range(c_idx + 1, b_idx):
                            k_item = klines[idx]
                            k_open, k_close = float(k_item.open), float(k_item.close)
                            if calc_real_drop(k_open, k_close) >= 0.4:
                                has_rise_bc = True
                                break
                        if not has_rise_bc:
                            continue

                        # 匹配成功，记录详情并突破循环
                        found_match = True

                        def get_time_str(kline_item):
                            t = kline_item.timestamp
                            t_utc = t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t
                            return t_utc.astimezone(beijing_tz).strftime("%m-%d %H:%M")

                        strategy_details = {
                            "a_time_str": get_time_str(A),
                            "a_drop": round(a_drop, 2),
                            "a_close": round(a_close, 6),
                            "a_hours_ago": a_idx,
                            "b_time_str": get_time_str(B),
                            "b_drop": round(b_drop, 2),
                            "b_close": round(b_close, 6),
                            "b_hours_ago": b_idx,
                            "c_time_str": get_time_str(C),
                            "c_drop": round(c_drop, 2),
                            "c_close": round(c_close, 6),
                            "c_hours_ago": c_idx,
                            "current_price_d": round(current_price_d, 6),
                            "min_20h_price": round(min_20h_price, 6),
                            "last_trigger_price": round(last, 6) if last else 0,
                            "last_trigger_98": last_98_val,
                        }
                        break
                    if found_match:
                        break
                if found_match:
                    break

            if not found_match:
                return False

            logger.info(f"🔥 策略七触发（20小时阶梯连跌+收盘价依次递减）{exchange} {symbol} 价格：{current_price_d}")



            try:
                await save_signal(exchange, symbol, self.name, current_price_d)
                await send_signal_email(exchange, symbol, self.name, current_price_d, strategy_details)
            except Exception as mail_err:
                logger.error(f"策略七信号入库或邮件发送异常 {exchange} {symbol}: {str(mail_err)}", exc_info=True)

            return True

        except Exception as e:
            logger.error(f"策略七运行异常 {exchange} {symbol}: {e}", exc_info=True)
            return False