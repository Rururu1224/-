# strategies/extreme_drop_20d3.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging

logger = logging.getLogger(__name__)


class StrategyExtremeDrop20d(BaseStrategy):
    name = "extreme_drop_20d"

    async def run(self, exchange: str, symbol: str) -> bool:
        # ⚠️ 注意：该策略依赖 1d 周期，请确保 config.py 中的 TIMEFRAMES 包含 '1d'
        klines = await self.get_klines(exchange, symbol, limit=30, timeframe="1d")
        if len(klines) < 25:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史日线数据不足 25 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        today = klines[0]

        # ========== 📢 核心高频修改：从20秒高频流水表中提取当前最新即时价 ==========
        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            # 💡 安全兜底：如果高频表刚启动还没数据，就用未收盘K线的价格，防止策略卡死
            curr_price = float(today.close)

        # ========== 条件1：20秒最新价 ≤ 最近20天最低价 ==========
        # 💡 细节优化：计算20天最低价时，排除当前的第0根K线（即排除今天），防止最新的暴跌价格自己污染了历史最低价
        last20 = klines[1:21]
        min20 = min(float(k.low) for k in last20)
        if curr_price > min20:
            return False

        # ========== 条件2：基于20秒最新价计算，今日跌幅 ≥ 10% ==========
        o = float(today.open)
        today_drop = ((o - curr_price) / o) * 100
        if today_drop < 10:
            return False

        # ========== 条件3：往前5天内，存在连续两天A+B跌幅≥27%（属于历史形态，保持不变） ==========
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

        # ========== 条件4：20秒最新价 ≤ 上次触发价 × 0.98 ==========
        last_price = await self.get_last_trigger_price(exchange, symbol)
        if last_price is not None:
            if curr_price > last_price * 0.98:
                return False

        # ========== 📢 核心修改：策略触发，执行持久化记录和邮件通知 ==========
        try:
            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            logger.info(f" 策略触发成功 [{self.name}] -> {exchange} {symbol} 20秒实时价: {curr_price}，已发送邮件及存库")
        except Exception as e:
            logger.error(f" 策略 [{self.name}] 触发后发送邮件或存库失败: {e}")

        return True