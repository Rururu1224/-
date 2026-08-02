# strategies/drop_30d2.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging
from core.store import store
logger = logging.getLogger(__name__)


class StrategyDrop30d(BaseStrategy):
    name = "drop_30d"

    async def analyze(self, exchange: str, symbol: str) -> bool:



        klines = await self.get_klines(exchange, symbol, timeframe="1d", limit=40)
        if len(klines) < 30:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史日线数据不足 30 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        # 第 0 根代表当前未收盘的“今天”这根日线 K 线
        today = klines[0]

        # 20s读取一次作为当前价格
        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            curr_price = float(today.close)

        # ========== 🛠️ 条件 1：当前价格 <= 最近 30 天内的最小值 ==========
        last_30d = klines[1:31]
        min_price_30d = min(float(k.low) for k in last_30d)
        # 找到30天最小值对应的K线与时间
        min_30d_time = None
        for k in last_30d:
            if float(k.low) == min_price_30d:
                min_30d_time = k.timestamp
                break

        if curr_price > min_price_30d:
            return False

        # ========== 计算今天和昨天的跌幅 ==========
        today_open = float(today.open)
        today_drop = ((today_open - curr_price) / today_open) * 100

        # 昨天（下标 1）的实体收盘跌幅
        yesterday = klines[1] if len(klines) >= 2 else None
        yesterday_drop = 0.0
        if yesterday:
            y_open = float(yesterday.open)
            y_close = float(yesterday.close)
            yesterday_drop = ((y_open - y_close) / y_open) * 100

        # ========== 条件 2 & 条件 3：今天的每天跌幅>=30% 或者 今天的每天跌幅+前一天的跌幅>=30% ==========
        cond1 = today_drop >= 30.0
        cond2 = (today_drop + yesterday_drop) >= 30.0
        if not (cond1 or cond2):
            return False

        # ==========  条件 4：当前价格小于上次满足条件的 97% ==========
        last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
        # 按策略要求修改为 97% (0.97)
        last_97 = last_trigger_price * 0.97 if last_trigger_price else 0.0
        if last_trigger_price is not None:
            # 删除了错误的 `if curr_price > min_price_30d:` 判断，确保能正确比对上一次触发价
            if curr_price > last_trigger_price * 0.97:
                return False

        # 时间格式化函数
        def fmt_dt(dt):
            if not dt:
                return "无"
            return dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")

        # 组装邮件展示数据
        email_data = {
            "min_30d_price": round(min_price_30d, 4),
            "min_30d_time": fmt_dt(min_30d_time),
            "today_drop": round(today_drop, 2),
            "yesterday_drop": round(yesterday_drop, 2),
            "last_trigger_price": round(last_trigger_price, 4) if last_trigger_price else 0,
            "last_97": round(last_97, 4)
        }

        # ========== 条件全部完美通过，触发报警与记录 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            # 追加邮件数据参数
            await send_signal_email(exchange, symbol, self.name, curr_price, email_data)
            logger.info(
                f"🔥 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s实时现价: {curr_price}，今日实时跌幅: {today_drop:.2f}%, 昨天收盘跌幅: {yesterday_drop:.2f}%")




        except Exception as e:
            logger.error(f"❌ 策略 [{self.name}] 触发后通知/持久化失败: {e}")

        return True