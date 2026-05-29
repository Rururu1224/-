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

        # ========== 📢 核心高频修改：获取当前时刻最敏锐的 20 秒实时价格，作为当前时刻价格 B ==========
        curr_price_b = await self.get_realtime_price(exchange, symbol)
        if curr_price_b is None:
            # 💡 安全兜底：如果高频表刚启动还没数据，就临时采用未收盘K线的 close 价格
            curr_price_b = float(B_kline.close)

        # 2. 遍历过去的历史 K 线去寻找符合条件的 A 线（从下标 1 已经完全收盘的历史线开始找）
        for i in range(1, len(klines)):
            A = klines[i]
            A_time = A.timestamp

            # 🛠️ 条件 4：A 与 B 相差不超过 24 小时
            # (注意：因为 klines 是倒序排列，A_time 必然小于 B_time，这里计算绝对秒数)
            if (B_time - A_time).total_seconds() > 24 * 3600:
                continue

            a_open = float(A.open)
            a_low = float(A.low)

            # 🛠️ 条件 1：A的虚降 >= 1.5%（虚拟跌幅：从开盘到最低价的跌幅）
            virtual_drop = ((a_open - a_low) / a_open) * 100
            if virtual_drop < 1.5:
                continue

            # 🛠️ 条件 2：B <= A 最低价的 92%（B 为当前时刻的 20 秒高频现价）
            if curr_price_b > a_low * 0.92:
                continue

            # 🛠️ 条件 3：A 之前 6 小时内，至少有一个跌幅为 2% 的实体阴线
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

            # 🛠️ 条件 5：当前满足条件的价格小于等于上一次满足条件的 98%
            last_trigger_price = await self.get_last_trigger_price(exchange, symbol)
            if last_trigger_price is not None:
                if curr_price_b > last_trigger_price * 0.98:
                    continue

            # ========== ✨ 5大条件全部完美通过，触发报警与记录 ==========
            try:
                await save_signal(exchange, symbol, self.name, curr_price_b)
                await send_signal_email(exchange, symbol, self.name, curr_price_b)
                logger.info(
                    f"🔥 策略触发成功 [{self.name}] -> {exchange} {symbol} 20s当前时刻价 B: {curr_price_b}，已匹配历史 A 线时间: {A_time}")
            except Exception as e:
                logger.error(f"❌ 策略 [{self.name}] 触发后通知/持久化失败: {e}")

            return True

        return False