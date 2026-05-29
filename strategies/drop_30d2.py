# strategies/extreme_drop_20d3.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging

logger = logging.getLogger(__name__)


class StrategyExtremeDrop20d(BaseStrategy):
    name = "extreme_drop_20d"

    async def run(self, exchange: str, symbol: str) -> bool:
        klines = await self.get_klines(exchange, symbol, limit=30, timeframe="1d")
        if len(klines) < 25:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史日线数据不足 25 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        today = klines[0]

        # ========== 📢 核心修改：从20秒高频表中提取当前全网最新价 ==========
        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            curr_price = float(today.close)  # 安全兜底

        # ========== 条件1：20秒现价 ≤ 最近20天最低价（排除当前的最新K线，防止最新价格自己污染最低价） ==========
        last20 = klines[1:21]
        min20 = min(float(k.low) for k in last20)
        if curr_price > min20:
            return False

        # ========== 条件2：基于20秒现价计算今日跌幅 ≥ 10% ==========
        o = float(today.open)
        today_drop = ((o - curr_price) / o) * 100
        if today_drop < 10:
            return False

        # ========== 条件3：历史形态过滤（往前5天内，存在连续两天A+B跌幅≥27%）保持不变 ==========
        ok = False
        for i in range(1, 5):
            if i + 1 >= len(klines):
                break
            A = klines[i]
            B = klines[i + 1]
            dropA = ((float(A.open) - float(A.close)) / float(A.open)) * 100
            dropB = ((float(B.open) - float(B.close)) / float(B.open)) * 100
            if dropA + dropB >= 27:
                ok = True
                break
        if not ok:
            return False

        # ========== 条件4：20秒现价 ≤ 上次触发价 × 0.98 ==========
        last_price = await self.get_last_trigger_price(exchange, symbol)
        if last_price is not None:
            if curr_price > last_price * 0.98:
                return False

        # ========== 触发，执行持久化记录和邮件通知 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            logger.info(f" 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s价格: {curr_price}，已发送邮件及存库")
        except Exception as e:
            logger.error(f" 策略 [{self.name}] 触发后发送邮件或存库失败: {e}")

        return True