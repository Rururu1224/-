import asyncio
from datetime import datetime, timezone
import ccxt.async_support as ccxt
from config import Config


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
                # 保留你原本的代理硬编码形式
                "proxies": {
                    "http": "http://127.0.0.1:7890",
                    "https": "http://127.0.0.1:7890",
                },
                "aiohttp_proxy": "http://127.0.0.1:7890",
                "aiohttp_proxy_url": "http://127.0.0.1:7890",
            })

            # 🌟 核心改进：初始化时先预热加载 1 次市场元数据，把 exchangeInfo 写入内存
            # 彻底解决后续高频抓取时 exchangeInfo 超时断流的问题
            try:
                print(f"⏳ 正在预热加载 {ex_id} 市场元数据 (exchangeInfo)...")
                await ex.load_markets()
                print(f"✅ {ex_id} 预热完毕，市场数据已加载到内存！")
            except Exception as e:
                print(f"❌ {ex_id} 预热加载失败，请检查 7890 代理是否连通: {str(e)[:60]}")

            self.exchanges[ex_id] = ex

    async def fetch_kline(self, ex_id, symbol, tf, limit):
        ex = self.exchanges.get(ex_id)
        if not ex:
            return []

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

    # ======================== 📢 升级：20秒极速批量抓取最新实时价格 ========================
    async def fetch_all_realtime_prices(self, ex_id):
        """
        ⚡ 仅需 1 次 HTTP 请求直接拉取该交易所所有币种的价格，
        完美替代原来的逐个 fetch_ticker 循环，彻底防止 429 被封和代理卡死。
        """
        ex = self.exchanges.get(ex_id)
        if not ex:
            return []

        target_symbols = set(Config.SYMBOLS.get(ex_id, []))
        if not target_symbols:
            return []

        try:
            # 发起 1 次全量批量请求
            tickers = await ex.fetch_tickers()
            results = []
            now_dt = datetime.now(timezone.utc)

            for raw_symbol, ticker in tickers.items():
                # 兼容格式对齐（如 BTC/USDT:USDT 自动兼容为 BTC/USDT）
                base_symbol = raw_symbol.split(':')[0] if ':' in raw_symbol else raw_symbol

                if base_symbol in target_symbols or raw_symbol in target_symbols:
                    price = ticker.get('last') or ticker.get('close')
                    if price is not None:
                        results.append({
                            "exchange": ex_id,
                            "symbol": base_symbol,  # 对齐标准 Symbol
                            "price": float(price),
                            "timestamp": now_dt
                        })
            return results
        except Exception as e:
            print(f" 批量获取 {ex_id} 实时价格失败: {str(e)[:60]}")
            return []

    # 保留你原有的单币种抓取（作为备选）
    async def fetch_realtime_price(self, ex_id, symbol):
        """专门、极其轻量地获取当前的最新即时价格(Ticker)"""
        ex = self.exchanges.get(ex_id)
        if not ex:
            return None
        try:
            ticker = await ex.fetch_ticker(symbol)

            raw_ts = ticker.get('timestamp')
            if raw_ts is not None:
                dt = datetime.fromtimestamp(raw_ts / 1000, tz=timezone.utc)
            else:
                dt = datetime.now(timezone.utc)
            return {
                "exchange": ex_id,
                "symbol": symbol,
                "price": float(ticker['last']),
                "timestamp": dt
            }
        except Exception as e:
            print(f" 获取 {ex_id} {symbol} 实时价格失败: {str(e)[:50]}")
            return None

    async def close(self):
        for ex in self.exchanges.values():
            try:
                await ex.close()
            except:
                pass