from .base import BaseStrategy, calc_real_drop
from .signal_helper import save_signal, send_signal_email

class StrategyABCD28(BaseStrategy):
    name = "abcd28"

    async def run(self, exchange: str, symbol: str) -> bool:
        if exchange not in ["binance", "gateio"]:
            return False

        klines = await self.get_klines(exchange, symbol, 2)
        if len(klines) < 40:
            return False

        D = klines[0]
        d_close = float(D.close)

        for i, C in enumerate(klines[1:11]):
            for j, B in enumerate(klines[i+1:i+16]):
                for A in klines[j+1:j+16]:
                    drop_A = calc_real_drop(float(A.open), float(A.close))
                    drop_B = calc_real_drop(float(B.open), float(B.close))
                    drop_C = calc_real_drop(float(C.open), float(C.close))

                    if not (drop_A <= -2.2 and drop_B <= -2.2 and drop_C <= -2.2):
                        continue

                    if not (float(A.close) > float(B.close) > float(C.close)):
                        continue

                    if not (d_close < float(C.close) * 0.97 and d_close < float(A.close) * 0.90):
                        continue

                    low8 = min(float(k.low) for k in klines[:8])
                    max10_close = max(float(k.close) for k in klines[:10])
                    if not (d_close <= low8 and d_close <= max10_close * 0.93):
                        continue

                    last_price = await self.get_last_trigger_price(exchange, symbol)
                    if last_price:
                        last_price = float(last_price)
                        if d_close >= last_price * 0.98:
                            continue

                    await save_signal(exchange, symbol, self.name, d_close)
                    await send_signal_email(exchange, symbol, self.name, d_close)
                    return True
        return False