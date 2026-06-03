# strategies/vd_hourly1.py
# strategies/vd_hourly1.py
from .base import BaseStrategy
from .signal_helper import save_signal, send_signal_email
import logging

logger = logging.getLogger(__name__)


class StrategyVDHourly(BaseStrategy):
    name = "vd_hourly"

    async def run(self, exchange: str, symbol: str) -> bool:
        # 1. 调取最近 100 条历史一小时 K 线
        klines = await self.get_klines(exchange, symbol, timeframe="1h", limit=100)
        if len(klines) < 30:
            logger.warning(
                f"[{self.name}] {exchange} {symbol} 历史小时线数据不足 30 条(当前仅 {len(klines)} 条)，跳过检测")
            return False

        # 第 0 根代表当前未收盘的这一小时 K 线
        B_kline = klines[0]
        B_time = B_kline.timestamp


        curr_price_b = await self.get_realtime_price(exchange, symbol)
        if curr_price_b is None:

            curr_price_b = float(B_kline.close)

        # 2. 遍历过去的历史 K 线去寻找符合条件的 A 线（从下标 1 已经完全收盘的历史线开始找）
        for i in range(1, len(klines)):
            A = klines[i]
            A_time = A.timestamp


            # (注意：因为 klines 是倒序排列，A_time 必然小于 B_time，这里计算绝对秒数)
            if (B_time - A_time).total_seconds() > 24 * 3600:
                continue

            a_open = float(A.open)
            a_low = float(A.low)


            virtual_drop = ((a_open - a_low) / a_open) * 100
            if virtual_drop < 1.5:
                continue


            if curr_price_b > a_low * 0.92:
                continue


            # 也就是从 A 线的下一根（i+1）开始往前查 6 小时
            found_6h_drop = False
            for j in range(i + 1, len(klines)):
                j_time = klines[j].timestamp

                # 限制在 A 之前的 6 小时内
                if (A_time - j_time).total_seconds() > 6 * 3600:
                    break

                j_open = float(klines[j].open)
                j_close = float(klines[j].close)

                # 计算实体收盘跌幅
                real_drop = ((j_open - j_close) / j_open) * 100
                if real_drop >= 2.0:
                    found_6h_drop = True
                    break

            if not found_6h_drop:
                continue


            last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
            if last_trigger_price is not None:
                if curr_price_b > last_trigger_price * 0.98:
                    continue

            # ========== 5大条件全部完美通过，触发报警与记录 ==========
            try:
                await save_signal(exchange, symbol, self.name, curr_price_b)
                await send_signal_email(exchange, symbol, self.name, curr_price_b)
                logger.info(
                    f" 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s当前时刻价 B: {curr_price_b}，已匹配历史 A 线时间: {A_time}")
            except Exception as e:
                logger.error(f" 策略 [{self.name}] 触发后通知/持久化失败: {e}")

            return True

        return False