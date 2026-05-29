import ccxt.async_support as ccxt
from config import Config
from datetime import datetime, timezone


class CryptoCrawler:

    def __init__(self):
        self.exchanges = {}

    # 异步函数
    async def init_exchanges(self):
        for ex_id in Config.EXCHANGES:
            cls = getattr(ccxt, ex_id)
            ex = cls({
                "enableRateLimit": True,
                "timeout": 20000,
                "proxies": {
                    "http": "http://127.0.0.1:7890",
                    "https": "http://127.0.0.1:7890",
                },
                "aiohttp_proxy": "http://127.0.0.1:7890",
                "aiohttp_proxy_url": "http://127.0.0.1:7890",
            })
            self.exchanges[ex_id] = ex

    async def fetch_kline(self, ex_id, symbol, tf, limit):
        ex = self.exchanges[ex_id]
        try:
            ohlcv = await ex.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
        except Exception as e:
            print(f" {ex_id} {tf}周期{symbol} 访问失败：{str(e)[:60]}")
            return []

        data = []
        for row in ohlcv:
            ts = row[0]
            dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
            o = float(row[1])
            h = float(row[2])
            l = float(row[3])
            c = float(row[4])

            # 计算涨跌幅
            if o != 0:
                change = round((c - o) / o * 100, 2)
            else:
                change = 0

            data.append({
                "exchange": ex_id,
                "symbol": symbol,
                "timestamp": dt,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "change_percent": change,
                "timeframe": tf
            })
        return data

    # ======================== 📢 核心追加：获取20秒最新实时价格 ========================
    async def fetch_realtime_price(self, ex_id, symbol):
        """专门、极其轻量地获取当前的最新即时价格(Ticker)"""
        ex = self.exchanges.get(ex_id)
        if not ex:
            return None
        try:
            # fetch_ticker 极为轻量，只返回当前最新快照，不容易触发频率限制
            ticker = await ex.fetch_ticker(symbol)

            raw_ts = ticker.get('timestamp')
            if raw_ts is not None:
                dt = datetime.fromtimestamp(raw_ts / 1000, tz=timezone.utc)
            else:
                dt = datetime.now(timezone.utc)
            return {
                "exchange": ex_id,
                "symbol": symbol,
                "price": float(ticker['last']),  # 获取最新成交价
                "timestamp": dt
            }
        except Exception as e:
            # 使用 print 打印，防止高频刷爆主系统的核心日志文件
            print(f" 获取 {ex_id} {symbol} 实时价格失败: {str(e)[:50]}")
            return None

    async def close(self):
        for ex in self.exchanges.values():
            try:
                await ex.close()
            except:
                pass