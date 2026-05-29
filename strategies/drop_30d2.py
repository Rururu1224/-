# strategies/drop_30d2.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging

logger = logging.getLogger(__name__)


class StrategyDrop30d(BaseStrategy):
    name = "drop_30d"

    async def run(self, exchange: str, symbol: str) -> bool:
        # ⚠️ 注意：该策略依赖 1d 周期，请确保 config.py 中的 TIMEFRAMES 包含 '1d'
        klines = await self.get_klines(exchange, symbol, timeframe="1d", limit=40)
        if len(klines) < 30:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史日线数据不足 30 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        # 第 0 根代表当前未收盘的“今天”这根日线 K 线
        today = klines[0]

        # ========== 📢 核心高频修改：获取当前时刻最敏锐的 20 秒实时价格，作为当前价格 ==========
        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            # 💡 安全兜底：如果高频表刚启动还没数据，就临时采用未收盘K线的 close 价格
            curr_price = float(today.close)

        # ========== 🛠️ 条件 1：当前价格 <= 最近 30 天内的最小值 ==========
        # 💡 细节优化：提取过去 30 天的历史 K 线时，从下标 1（昨天）开始数 30 天（也就是 klines[1:31]），
        # 排除代表“今天”的下标 0。这样可以防止今天盘中砸出来的最新价格自己污染了历史最低价。
        last_30d = klines[1:31]
        min_price_30d = min(float(k.low) for k in last_30d)
        if curr_price > min_price_30d:
            return False

        # ========== 计算今天和昨天的跌幅 ==========
        # 今天开盘价
        today_open = float(today.open)
        # 📢 核心高频计算：基于当前时刻最新的 20秒价格 计算今天的盘中实时跌幅
        today_drop = ((today_open - curr_price) / today_open) * 100

        # 昨天（下标 1）的实体收盘跌幅
        yesterday = klines[1] if len(klines) >= 2 else None
        yesterday_drop = 0.0
        if yesterday:
            y_open = float(yesterday.open)
            y_close = float(yesterday.close)
            yesterday_drop = ((y_open - y_close) / y_open) * 100

        # ========== 🛠️ 条件 2 & 条件 3：今天的每天跌幅>=30% 或者 今天的每天跌幅+前一天的跌幅>=30% ==========
        cond1 = today_drop >= 30.0
        cond2 = (today_drop + yesterday_drop) >= 30.0
        if not (cond1 or cond2):
            return False

        # ========== 🛠️ 条件 4：当前价格小于上次满足条件的 98% ==========
        last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
        if last_trigger_price is not None:
            if curr_price > last_trigger_price * 0.98:
                return False

        # ========== ✨ 条件全部完美通过，触发报警与记录 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            logger.info(
                f"🔥 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s实时现价: {curr_price}，今日实时跌幅: {today_drop:.2f}%, 昨天收盘跌幅: {yesterday_drop:.2f}%")
        except Exception as e:
            logger.error(f"❌ 策略 [{self.name}] 触发后通知/持久化失败: {e}")

        return True