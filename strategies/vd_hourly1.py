# strategies/vd_hourly1.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging
logger = logging.getLogger(__name__)

class StrategyVDHourly(BaseStrategy):
    name = "vd_hourly"

    async def run(self, exchange: str, symbol: str) -> bool:
        klines = await self.get_klines(exchange, symbol, timeframe="1h", limit=100)
        if len(klines) < 30:
            logger.warning(f"[{self.name}] {exchange} {symbol} 历史小时线数据不足 30 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        B = klines[0]
        B_time = B.timestamp

        # ========== 📢 核心修改：从20秒高频表中提取当前的最新价格，替代原先的 B.close ==========
        curr_price = await self.get_realtime_price(exchange, symbol)
        if curr_price is None:
            curr_price = float(B.close) # 安全兜底

        for i in range(1, len(klines)):
            A = klines[i]
            A_time = A.timestamp

            # 排除超过24小时的老K线
            if (A_time - B_time).total_seconds() > 24 * 3600:
                continue

            a_open = float(A.open)
            a_low = float(A.low)
            virtual_drop = (a_open - a_low) / a_open * 100
            if virtual_drop < 1.5:
                continue

            # 📢 核心判断：20秒实时价格是否比 A.low 还要低 8%？
            if curr_price > a_low * 0.92:
                continue

            # 往下寻找 A 线前 6 小时内是否有跌幅 >= 2% 的阴线（形态维持不变）
            found = False
            for j in range(i + 1, len(klines)):
                j_time = klines[j].timestamp
                if (A_time - j_time).total_seconds() > 6 * 3600:
                    break
                j_open = float(klines[j].open)
                j_close = float(klines[j].close)
                drop = (j_open - j_close) / j_open * 100
                if drop >= 2:
                    found = True
                    break
            if not found:
                continue

            # 验证上次触发价
            last_price = await self.get_last_trigger_price(exchange, symbol)
            if last_price is not None:
                if curr_price > last_price * 0.98:
                    continue

            # ========== 执行持久化记录和邮件通知 ==========
            try:
                await save_signal(exchange, symbol, self.name, curr_price)
                await send_signal_email(exchange, symbol, self.name, curr_price)
                logger.info(f" 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s即时价格: {curr_price}，已发送邮件及存库")
            except Exception as e:
                logger.error(f" 策略 [{self.name}] 触发后发送邮件或存库失败: {e}")

            return True

        return False