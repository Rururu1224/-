from .base import BaseStrategy, calc_virtual_drop, calc_real_drop
from .signal_helper import save_signal, send_signal_email

class StrategyVDABC98(BaseStrategy):
    name = "vd_abc98"

    async def run(self, exchange: str, symbol: str) -> bool:
        klines = await self.get_klines(exchange, symbol, 3)
        if len(klines) < 30:
            return False

        C = klines[0]
        B = klines[20]
        A = klines[30]
        if not (A and B and C):
            return False

        is_specific = True
        if exchange == "binance" and not is_specific:
            vd_A_th, vd_B_th = 2.0, 2.5
        else:
            vd_A_th, vd_B_th = 1.0, 1.5

        vd_A = calc_virtual_drop(float(A.open), float(A.low))  #虚降
        vd_B = calc_virtual_drop(float(B.open), float(B.low))
        if not (vd_A >= vd_A_th and vd_B >= vd_B_th):
            return False

        if not float(A.close) > float(B.close):
            return False

        if not float(C.close) <= float(B.low) * 0.98:
            return False

        bc_klines = klines[1:20]
        drop_th = -2.5 if (exchange == "binance" and not is_specific) else -2.0
        cond_bc = False
        for k in bc_klines:
            real = calc_real_drop(float(k.open), float(k.close))
            if real <= drop_th and float(B.close) > float(k.close):
                cond_bc = True
                break
        if not cond_bc:
            return False

        low8 = min(float(k.low) for k in klines[:8])
        max10_close = max(float(k.close) for k in klines[:10])
        c_close = float(C.close)

        if not (c_close <= low8 and c_close <= max10_close * 0.92):
            return False

        last_price = await self.get_last_trigger_price(exchange, symbol)
        if last_price:
            last_price = float(last_price)
            ratio = 0.98 if exchange == "binance" else 0.96
            if c_close >= last_price * ratio:
                return False

        await save_signal(exchange, symbol, self.name, c_close)
        await send_signal_email(exchange, symbol, self.name, c_close)
        return True