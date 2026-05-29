# strategies/extreme_drop_20d3.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging

logger = logging.getLogger(__name__)


class StrategyExtremeDrop20d(BaseStrategy):
    name = "extreme_drop_20d"

    async def run(self, exchange: str, symbol: str) -> bool:
        # ⚠️ 注意：该策略依赖 1d 周期，请确保 config.py 中的 TIMEFRAMES 包含 '1d'
        klines = await self.get_klines(exchange, symbol, limit=40, timeframe="1d")
        if len(klines) < 25:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史日线数据不足 25 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        # 第 0 根代表当前未收盘的“今天”这根日线 K 线
        today = klines[0]

        # ========== 📢 核心高频修改：获取当前时刻最敏锐的 20 秒实时价格，作为当前价格 ==========
        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            # 💡 安全兜底：如果高频表刚启动还没数据，就临时采用未收盘K线的 close 价格
            curr_price = float(today.close)

        # ========== 🛠️ 条件 1：当前价格 <= 最近 20 天内的最小值 ==========
        # 💡 细节优化：提取最近 20 天的历史 K 线时，从下标 1（昨天）开始往回数 20 天（即 klines[1:21]），
        # 排除代表“今天”的下标 0。这样可以防止今天盘中砸出来的最新价格自己污染了历史最低价。
        last20 = klines[1:21]
        min20 = min(float(k.low) for k in last20)
        if curr_price > min20:
            return False

        # ========== 🛠️ 条件 2：当前每天跌幅 >= 10% ==========
        # 📢 核心高频计算：基于当前时刻最新的 20秒价格 计算今天的盘中实时跌幅
        today_open = float(today.open)
        today_drop = ((today_open - curr_price) / today_open) * 100
        if today_drop < 10.0:
            return False

        # ========== 🛠️ 条件 3：之前的 5 天内，存在 AB 连续跌（A+B 的跌幅 >= 27%） ==========
        # 这里的“之前5天内”指的是今天之前的历史形态，因此从下标 1（昨天）开始往回遍历 5 天
        found_history_drop = False
        for i in range(1, 6):
            if i + 1 >= len(klines):
                break
            A = klines[i + 1]  # 较早的那一天
            B = klines[i]  # 紧接着 A 的后一天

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
                    break

        if not found_history_drop:
            return False

        # ========== 🛠️ 条件 4：当前价格小于上次满足条件的 98% ==========
        last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
        if last_trigger_price is not None:
            if curr_price > last_trigger_price * 0.98:
                return False

        # ========== ✨ 4大条件全部完美通过，触发报警与记录 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            logger.info(
                f"🔥 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s实时现价: {curr_price}，今日实时跌幅: {today_drop:.2f}%")
        except Exception as e:
            logger.error(f"❌ 策略 [{self.name}] 触发后通知/持久化失败: {e}")

        return True