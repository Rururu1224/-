import ccxt.pro as ccxt  # 或者使用 import ccxt as ccxt，取决于你是否使用了异步基础库
import asyncio
from datetime import datetime, timezone  # 📢 确保引入了高频时间戳解析需要的库
from config import Config


class CryptoCrawler:
    def __init__(self):
        self.exchanges = {}

    async def init_exchanges(self):
        """初始化配置中所有的交易所实例"""
        for ex_id in Config.EXCHANGES:
            if ex_id not in self.exchanges:
                # 动态初始化交易所，例如 ccxt.binance() 或 ccxt.gateio()
                ex_class = getattr(ccxt, ex_id)
                # 开启异步模式并加载配置
                self.exchanges[ex_id] = ex_class({
                    'enableRateLimit': True,  # 开启自带的频控，防封IP
                    'timeout': 15000,
                })
                # 如果有 API Key 配置，可以在这里加载
                # if hasattr(Config, 'API_KEYS') and ex_id in Config.API_KEYS:
                #     self.exchanges[ex_id].apiKey = Config.API_KEYS[ex_id]['apiKey']
                #     self.exchanges[ex_id].secret = Config.API_KEYS[ex_id]['secret']

    async def fetch_kline(self, ex_id: str, symbol: str, timeframe: str, limit: int = 100):
        """原有的获取标准 K 线数据函数"""
        ex = self.exchanges.get(ex_id)
        if not ex:
            return []

        try:
            # 交易所异步请求K线
            ohlcv = await ex.fetch_ohlcv(symbol, timeframe, limit=limit)
            klines = []
            for item in ohlcv:
                # 转换时间戳为带时区的 datetime
                ts = datetime.fromtimestamp(item[0] / 1000, tz=timezone.utc)

                # 计算单根K线的涨跌幅
                open_p = float(item[1])
                close_p = float(item[4])
                change_pct = ((close_p - open_p) / open_p * 100) if open_p != 0 else 0.0

                klines.append({
                    "exchange": ex_id,
                    "symbol": symbol,
                    "timestamp": ts,
                    "open": open_p,
                    "high": float(item[2]),
                    "low": float(item[3]),
                    "close": close_p,
                    "change_percent": change_pct,
                    "timeframe": timeframe
                })
            return klines
        except Exception as e:
            import logging
            logging.error(f"❌ 抓取 K 线失败 {ex_id} | {symbol} | {timeframe}: {str(e)[:100]}")
            return []

    # ======================== 📢 核心追加：获取20秒最新实时价格 ========================
    async def fetch_realtime_price(self, ex_id, symbol):
        """专门、极其轻量地获取当前的最新即时价格(Ticker)"""
        ex = self.exchanges.get(ex_id)
        if not ex:
            return None
        try:
            # fetch_ticker 极为轻量，不容易触发频率限制被封IP
            ticker = await ex.fetch_ticker(symbol)
            return {
                "exchange": ex_id,
                "symbol": symbol,
                "price": float(ticker['last']),  # 获取最新成交价
                "timestamp": datetime.fromtimestamp(ticker['timestamp'] / 1000, tz=timezone.utc)
            }
        except Exception as e:
            # 使用 print 打印，防止刷爆主系统日志
            print(f"⚠️ 获取 {ex_id} {symbol} 实时价格失败: {str(e)[:50]}")
            return None

    async def close(self):
        """优雅关闭所有交易所连接，释放资源"""
        for ex_id, ex in self.exchanges.items():
            try:
                await ex.close()
            except Exception:
                pass