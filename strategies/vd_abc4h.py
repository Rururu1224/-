from .base import BaseStrategy, calc_virtual_drop
from .signal_helper import save_signal, send_signal_email

class StrategyVDABC4H(BaseStrategy):
    name = "vd_abc4h"

    async def run(self, exchange: str, symbol: str) -> bool:
        klines = await self.get_klines(exchange, symbol, 5)
        if len(klines) < 22:
            return False

        C = klines[0]
        c_close = float(C.close)

        for i, B in enumerate(klines[1:13]):
            for A in klines[i+1:i+11]:
                vd_A = calc_virtual_drop(float(A.open), float(A.low))
                vd_B = calc_virtual_drop(float(B.open), float(B.low))
                if not (vd_A >= 3.0 and vd_B >= 3.0):
                    continue

                if not float(A.close) > float(B.close):
                    continue

                if not c_close <= float(B.low) * 0.98:
                    continue

                low2 = min(float(k.low) for k in klines[:2])
                if c_close > low2:
                    continue

                last_price = await self.get_last_trigger_price(exchange, symbol)
                if last_price:
                    last_price = float(last_price)
                    ratio = 0.98 if exchange == "binance" else 0.96
                    if c_close >= last_price * ratio:
                        continue

                await save_signal(exchange, symbol, self.name, c_close)
                await send_signal_email(exchange, symbol, self.name, c_close)
                return True
        return False