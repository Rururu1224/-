import logging
from typing import List, Optional
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy
from strategies.signal_helper import save_signal, send_signal_email
from database import AsyncSessionLocal, StrategySignal
from sqlalchemy import select

logger = logging.getLogger(__name__)


class StrategyVdHourly(BaseStrategy):
    name = "vd_hourly"

    async def run(self, exchange: str, symbol: str) -> bool:
        """
        策略一：单位时间一小时 (vd_hourly)

        条件逻辑：
        1. A时刻之前两天内每日的涨幅没有超过10%（每日涨跌幅 <= 10%），且前四天之内没有每日涨幅超过20%（每日涨跌幅 <= 20%）。
        2. 距离当前时刻（B）前16小时之内没有涨幅 >= 5% 的 1H K线。
        3. A时刻必须是阴线/跌 (a_close < a_open)，且 A时刻的虚降 >= 1.4% ( (close - low) / open * 100 >= 1.4% )。
        4. 当前时刻 B 价格 <= A时刻最低价的 97% ( B_price <= A_low * 0.97 )。
        5. B 最近 6 小时内（近 6 根 1H K线），至少有一个跌幅 >= 2% 的点，令其为 E。
           【新增】：E 必须是阴线/跌 (e_close < e_open)。
        6. E 的收盘价 <= A 的收盘价 ( E_close <= A_close )。
        7. B 的价格 <= 最近四个小时的最低价。
        8. A 与 B 相差不超过 24 小时。
        9. 当前满足条件的价格 <= 上一次满足条件的 98%。
        """
        beijing_tz = timezone(timedelta(hours=8))

        # -------------------------------------------------------------
        # 1. 获取当前实时价格 B
        # -------------------------------------------------------------
        current_price = await self.get_realtime_price(exchange, symbol)

        # -------------------------------------------------------------
        # 2. 拉取数据 (1H K线 与 1D K线)
        # -------------------------------------------------------------
        hourly_klines: List = await self.get_klines(exchange, symbol, timeframe="1h", limit=40)
        daily_klines: List = await self.get_klines(exchange, symbol, timeframe="1d", limit=15)

        if len(hourly_klines) < 25 or len(daily_klines) < 6:
            return False

        # 确保 1H K线按时间降序（最新在前）
        hourly_klines = sorted(hourly_klines, key=lambda x: x.timestamp, reverse=True)

        if current_price is None:
            current_price = float(hourly_klines[0].close)

        # -------------------------------------------------------------
        # 3. 校验 条件2：距离当前时刻(B)前 16 小时之内没有 1H 涨幅 >= 5%
        # -------------------------------------------------------------
        check_16h_klines = hourly_klines[:16]
        for hk in check_16h_klines:
            o_val = float(hk.open)
            c_val = float(hk.close)
            if o_val > 0:
                h_change = ((c_val - o_val) / o_val) * 100
                if h_change >= 5.0:
                    return False

        # -------------------------------------------------------------
        # 4. 校验 条件7：B 的价格 <= 最近 4 个小时的最低价
        # -------------------------------------------------------------
        last_4h_klines = hourly_klines[:4]
        lowest_4h = min(float(hk.low) for hk in last_4h_klines)
        if current_price > lowest_4h:
            return False

        # -------------------------------------------------------------
        # 5. 校验 条件5 & 6：B 最近 6 小时内至少有一个跌幅 >= 2% 的点 E
        # -------------------------------------------------------------
        last_6h_klines = hourly_klines[:6]
        e_candidates = []
        for hk in last_6h_klines:
            o_val = float(hk.open)
            c_val = float(hk.close)

            # 【新增要求】：E 必须是阴线（跌）且跌幅 >= 2%
            if c_val < o_val and o_val > 0:
                drop_rate = ((o_val - c_val) / o_val) * 100
                if drop_rate >= 2.0:
                    e_candidates.append({
                        "kline": hk,
                        "drop": round(drop_rate, 2),
                        "close": c_val,
                        "time_str": hk.timestamp.astimezone(beijing_tz).strftime("%Y-%m-%d %H:%M")
                    })

        if not e_candidates:
            return False  # 最近6小时内没有符合条件的 E 点

        # -------------------------------------------------------------
        # 6. 遍历寻找满足条件的 A 时刻 (A 与 B 相差不超过 24 小时)
        # -------------------------------------------------------------
        a_matched = False
        target_a_kline = None
        target_e_info = None
        a_vd_val = 0.0
        a_low_val = 0.0
        a_close_val = 0.0
        a_hours_diff = 0

        for h_idx in range(1, 25):
            if h_idx >= len(hourly_klines):
                break

            candidate_a = hourly_klines[h_idx]
            a_open = float(candidate_a.open)
            a_close = float(candidate_a.close)
            a_low = float(candidate_a.low)

            if a_open <= 0:
                continue

            # 【新增要求】：A 必须是阴线（跌）
            if a_close >= a_open:
                continue

            # 条件3：A 的虚降 >= 1.4% => (close - low) / open * 100 >= 1.4%
            a_vd = ((a_close - a_low) / a_open) * 100
            if a_vd < 1.4:
                continue

            # 条件4：B <= A 最低价的 97%
            a_low_97 = round(a_low * 0.97, 8)
            if current_price > a_low_97:
                continue

            # 条件6：E 的收盘价 <= A 的收盘价
            valid_e = None
            for e_item in e_candidates:
                if e_item["close"] <= a_close:
                    valid_e = e_item
                    break

            if not valid_e:
                continue  # 找不到符合 E_close <= A_close 的 E 点

            # 条件1：A时刻之前两天内每日涨幅未超过10%，前四天之内没有涨幅超过20%
            a_dt = candidate_a.timestamp
            if not self._check_daily_rise_limits(a_dt, daily_klines):
                continue

            # 找到匹配的 A 点与 E 点
            a_matched = True
            target_a_kline = candidate_a
            target_e_info = valid_e
            a_vd_val = round(a_vd, 2)
            a_low_val = a_low
            a_close_val = a_close
            a_hours_diff = h_idx
            break

        if not a_matched or target_a_kline is None:
            return False

        # -------------------------------------------------------------
        # 7. 校验 条件9：当前满足条件的价格 <= 上一次满足条件的 98%
        # -------------------------------------------------------------
        last_signal_price = await self.get_last_signal_price(exchange, symbol, self.name)
        price_threshold = 0.0

        if last_signal_price is not None:
            price_threshold = round(last_signal_price * 0.98, 8)
            if current_price > price_threshold:
                logger.info(
                    f"[{self.name}] {exchange} {symbol} 触发拦截：当前价格 {current_price} > 上次触发价98%({price_threshold})"
                )
                return False

        # -------------------------------------------------------------
        # 8. 触发报警，组装数据并下发邮件与入库
        # -------------------------------------------------------------
        a_time_str = target_a_kline.timestamp.astimezone(beijing_tz).strftime("%Y-%m-%d %H:%M")

        detail_info = {
            "a_time_str": a_time_str,
            "e_time_str": target_e_info["time_str"],
            "drop_a": a_vd_val,
            "a_low": a_low_val,
            "a_low_97": round(a_low_val * 0.97, 8),
            "current_price_b": current_price,
            "lowest_4h": lowest_4h,
            "e_drop": target_e_info["drop"],
            "e_close": target_e_info["close"],
            "a_close": a_close_val,
            "a_b_hours_diff": a_hours_diff,
            "last_trigger_price": last_signal_price if last_signal_price else 0.0,
            "last_trigger_98": price_threshold,
            "two_days_over_10": "否",
            "two_over_10_time": "正常",
            "two_over_10_rate": 0,
            "four_days_over_20": "否",
            "over_20_day_time": "正常",
            "over_20_day_rate": 0
        }

        try:
            await save_signal(exchange, symbol, self.name, current_price)
            await send_signal_email(exchange, symbol, self.name, current_price, detail_info)
            logger.info(
                f"🔥【{self.name}】触发 {exchange} {symbol} 当前价:{current_price} | A点({a_time_str}) 虚降:{a_vd_val}% | E点跌幅:{target_e_info['drop']}%"
            )
        except Exception as e:
            logger.error(f"[{self.name}] 信号保存/发信失败 {exchange} {symbol}: {str(e)}", exc_info=True)

        return True

    def _check_daily_rise_limits(self, a_timestamp: datetime, daily_klines: List) -> bool:
        """
        校验条件1（严格按原版返回 bool 保持兼容）：
        - A时刻之前两天内每日涨幅没有超过 10%
        - A时刻之前四天之内没有每日涨幅超过 20%
        """
        if not daily_klines:
            return False

        # 【核心修复】：强行按时间降序排列，防止接口返回升序导致索引倒置找错历史天数
        sorted_daily = sorted(daily_klines, key=lambda x: x.timestamp, reverse=True)

        # 找到 A 点所在日期的基准点
        a_day_idx = None
        for idx, dk in enumerate(sorted_daily):
            if dk.timestamp <= a_timestamp:
                a_day_idx = idx
                break

        if a_day_idx is None:
            return False

        # 取 A 点之前 2 天的日线
        prev_2d = sorted_daily[a_day_idx + 1: a_day_idx + 3]
        for dk in prev_2d:
            o = float(dk.open)
            c = float(dk.close)
            h = float(dk.high)
            if o > 0:
                # 实体涨幅与最高影线涨幅，任一超 10% 即拦截
                body_change = ((c - o) / o) * 100
                high_change = ((h - o) / o) * 100
                if body_change > 10.0 or high_change > 10.0:
                    return False

        # 取 A 点之前 4 天的日线
        prev_4d = sorted_daily[a_day_idx + 1: a_day_idx + 5]
        for dk in prev_4d:
            o = float(dk.open)
            c = float(dk.close)
            h = float(dk.high)
            if o > 0:
                body_change = ((c - o) / o) * 100
                high_change = ((h - o) / o) * 100
                if body_change > 20.0 or high_change > 20.0:
                    return False

        return True

    async def get_last_signal_price(self, exchange: str, symbol: str, strategy_name: str) -> Optional[float]:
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
            logger.error(f"[{self.name}] 查询 {exchange} {symbol} 历史信号失败: {str(e)}", exc_info=True)
            return None