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
            logger.warning(f"[{self.name}] {exchange} {symbol} 历史日线数据不足 30 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        today = klines[0]
        curr_price = float(today.close)
        last_30d = klines[:30]
        min_price_30d = min(float(k.low) for k in last_30d)
        if curr_price > min_price_30d:
            return False

        today_open = float(today.open)
        today_drop = ((today_open - curr_price) / today_open) * 100

        yesterday = klines[1] if len(klines) >= 2 else None
        yesterday_drop = 0.0
        if yesterday:
            y_open = float(yesterday.open)
            y_close = float(yesterday.close)
            yesterday_drop = ((y_open - y_close) / y_open) * 100

        cond1 = today_drop >= 30
        cond2 = (today_drop + yesterday_drop) >= 30
        if not (cond1 or cond2):
            return False

        # ========== 📢 核心修改：策略触发，执行持久化记录和邮件通知 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            logger.info(f" 策略触发成功 [{self.name}] -> {exchange} {symbol} 价格: {curr_price}，已发送邮件及存库")
        except Exception as e:
            logger.error(f" 策略 [{self.name}] 触发后发送邮件或存库失败: {e}")

        return True