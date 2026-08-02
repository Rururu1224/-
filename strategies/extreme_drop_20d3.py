# strategies/extreme_drop_20d3.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging
from core.store import store
logger = logging.getLogger(__name__)


class StrategyExtremeDrop20d(BaseStrategy):
    name = "extreme_drop_20d"

    async def analyze(self, exchange: str, symbol: str) -> bool:



        #  注意：该策略依赖 1d 周期，请确保 config.py 中的 TIMEFRAMES 包含 '1d'
        klines = await self.get_klines(exchange, symbol, limit=40, timeframe="1d")
        if len(klines) < 25:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史日线数据不足 25 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        # 第 0 根代表当前未收盘的“今天”这根日线 K 线
        today = klines[0]

        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            curr_price = float(today.close)

        # ========== 🛠️ 条件 1：当前价格 <= 最近 20 天内的最小值 ==========
        last20 = klines[1:21]
        min20 = min(float(k.low) for k in last20)
        # 记录20天最小值时间
        min_20d_time = None
        for k in last20:
            if float(k.low) == min20:
                min_20d_time = k.timestamp
                break

        if curr_price > min20:
            return False

        # ========== 🛠️ 条件 2：当前每天跌幅 >= 10% ==========
        today_open = float(today.open)
        today_drop = ((today_open - curr_price) / today_open) * 100
        if today_drop < 10.0:
            return False

        # ==========  条件 3：之前的 5 天内，存在 AB 连续跌（A+B 的跌幅 >= 27%） ==========
        found_history_drop = False
        a_drop_val = 0.0
        b_drop_val = 0.0
        a_time = None
        b_time = None

        for i in range(1, 6):
            if i + 1 >= len(klines):
                break
            A = klines[i + 1]  # 较早的那一天
            B = klines[i]      # 紧接着 A 的后一天

            # 计算 A 的实体收盘跌幅
            open_A = float(A.open)
            close_A = float(A.close)
            drop_A = ((open_A - close_A) / open_A) * 100 if open_A != 0 else 0

            # 计算 B 的实体收盘跌幅
            open_B = float(B.open)
            close_B = float(B.close)
            drop_B = ((open_B - close_B) / open_B) * 100 if open_B != 0 else 0

            # AB 必须都是下跌的阴线（即开盘价 > 收盘价），且两者跌幅相加 >= 27%
            if close_A < open_A and close_B < open_B:
                if (drop_A + drop_B) >= 27.0:
                    found_history_drop = True
                    a_drop_val = round(drop_A, 2)
                    b_drop_val = round(drop_B, 2)
                    a_time = A.timestamp
                    b_time = B.timestamp
                    break

        if not found_history_drop:
            return False

        # ==========  条件 4：当前价格小于上次满足条件的 98% ==========
        last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
        last_98 = last_trigger_price * 0.98 if last_trigger_price else 0.0
        if last_trigger_price is not None:
            if curr_price > last_trigger_price * 0.98:
                return False

        # 时间格式化函数
        def fmt_dt(dt):
            if not dt:
                return "无"
            return dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")

        # 组装邮件展示数据
        email_data = {
            "min_20d_price": round(min20, 4),
            "min_20d_time": fmt_dt(min_20d_time),
            "today_drop": round(today_drop, 2),
            "a_drop": a_drop_val,
            "b_drop": b_drop_val,
            "a_time": fmt_dt(a_time),
            "b_time": fmt_dt(b_time),
            "last_trigger_price": round(last_trigger_price, 4) if last_trigger_price else 0,
            "last_98": round(last_98, 4)
        }

        # ========== 4大条件全部完美通过，触发报警与记录 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            # 追加邮件数据参数
            await send_signal_email(exchange, symbol, self.name, curr_price, email_data)
            logger.info(
                f" 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s实时现价: {curr_price}，今日实时跌幅: {today_drop:.2f}%")


        except Exception as e:
            logger.error(f" 策略 [{self.name}] 触发后通知/持久化失败: {e}")

        return True