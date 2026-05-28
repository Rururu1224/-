from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging

logger = logging.getLogger(__name__)


class StrategyTestTrigger(BaseStrategy):
    name = "test_trigger"

    async def run(self, exchange: str, symbol: str) -> bool:
        # 随便拿一条数据
        klines = await self.get_klines(exchange, symbol, timeframe="1h", limit=5)
        if not klines:
            return False

        curr_price = float(klines[0].close)

        # 强制触发发送逻辑
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            logger.info(f"📢 测试策略触发成功！")
        except Exception as e:
            logger.error(f"❌ 测试策略发送失败: {e}")

        return True