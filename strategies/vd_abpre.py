#假跌
from .base import BaseStrategy, calc_virtual_drop, calc_real_drop
from .signal_helper import save_signal, send_signal_email

class StrategyVDABPre(BaseStrategy):
    name = "vd_abpre"

    async def run(self, exchange: str, symbol: str) -> bool:
        klines = await self.get_klines(exchange, symbol, 2)
        if len(klines) < 20:
            return False

        B = klines[0]
        curr_price = float(B.close)
        candidates_A = klines[1:21] #取20根k线
        valid_A = []
        for a in candidates_A:
            vd = calc_virtual_drop(float(a.open), float(a.low))
            if vd >= 2.0:
                valid_A.append(a)

        if not valid_A:
            return False

        for A in valid_A:
            a_low = float(A.low)
            if curr_price > a_low * 0.96:
                continue

            idx_A = klines.index(A)
            pre_A = klines[idx_A+1:idx_A+7]
            cond_pre = False
            for k in pre_A:
                real = calc_real_drop(float(k.open), float(k.close))
                if real <= -2.0 and float(k.close) > float(A.close):
                    cond_pre = True
                    break
            if not cond_pre:
                continue

            between_AB = klines[1:idx_A]
            cond_between = False
            for k in between_AB:
                real = calc_real_drop(float(k.open), float(k.close))
                if real <= -2.0 and float(A.close) > float(k.close):
                    cond_between = True
                    break
            if not cond_between:
                continue

            low8 = min(float(k.low) for k in klines[:8])
            if curr_price > low8:
                continue

            max10_close = max(float(k.close) for k in klines[:10])
            if curr_price > max10_close * 0.93:
                continue

            last_price = await self.get_last_trigger_price(exchange, symbol)
            if last_price:
                last_price = float(last_price)
                ratio = 0.98 if exchange == "binance" else 0.96
                if curr_price >= last_price * ratio:
                    continue

            await save_signal(exchange, symbol, self.name, curr_price)
            await send_signal_email(exchange, symbol, self.name, curr_price)
            return True
        return False