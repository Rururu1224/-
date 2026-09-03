import asyncio
import json
import logging
import aiohttp
import websockets
from config import Config
from event_bus import event_bus

logger = logging.getLogger("ws_client")


class WSClient:
    def __init__(self):
        self.is_running = False
        self._task = None

    def _get_proxy(self):
        """获取本地代理配置"""
        return getattr(Config, "AIOHTTP_PROXY", None) or getattr(Config, "PROXY", None)

    async def run_forever(self, active_symbols: list = None):
        """使用 Binance 官方 Combined Stream 进行单连接监听"""
        self.is_running = True
        symbols = active_symbols or Config.SYMBOLS.get("binance", [])

        if not symbols:
            logger.warning("⚠️ WSClient: 未获取到任何有效币种，WS 监听未启动。")
            return

        # 1. 将 BTC/USDT 转换为 binance stream 格式 -> btcusdt@ticker
        streams = []
        for s in symbols:
            clean_symbol = s.replace("/", "").replace(":", "").lower()
            streams.append(f"{clean_symbol}@ticker")

        # 组合成 1 条 Combined URL
        stream_path = "/".join(streams)
        wss_url = f"wss://stream.binance.com:9443/ws/{stream_path}"
        proxy_url = self._get_proxy()

        logger.info(f"⚡ [原生 WS 模式] 正在建立 1 条长连接合并监听 {len(symbols)} 个交易对...")

        while self.is_running:
            try:
                # 2. 建立原生 WebSocket 连接（原生支持 HTTP/SOCKS 代理）
                async with websockets.connect(
                        wss_url,
                        proxy=proxy_url,
                        ping_interval=20,
                        ping_timeout=20,
                        close_timeout=10
                ) as websocket:
                    logger.info("✅ Binance WebSocket 长连接建立成功，开始实时接收行情...")

                    while self.is_running:
                        message = await websocket.recv()
                        data = json.loads(message)

                        # Binance ticker stream 推送数据格式解析
                        symbol_raw = data.get('s')  # 例如 BTCUSDT
                        price_str = data.get('c')  # 最新成交价

                        if symbol_raw and price_str:
                            # 还原标准 symbol 名称 (例如 BTC/USDT)
                            symbol = f"{symbol_raw[:-4]}/USDT" if symbol_raw.endswith("USDT") else symbol_raw
                            price = float(price_str)

                            # 发布全量 Ticker 事件
                            await event_bus.publish("market.ticker", {
                                "exchange": "binance",
                                "symbol": symbol,
                                "data": data
                            })

                            # 发布价格更新事件（触发策略计算）
                            await event_bus.publish("price.updated", {
                                "exchange": "binance",
                                "symbol": symbol,
                                "price": price,
                                "timestamp": data.get('E')
                            })

            except (websockets.ConnectionClosed, asyncio.TimeoutError, Exception) as e:
                if not self.is_running:
                    break
                logger.warning(f"⚠️ WS 连接中断 ({e})，5 秒后尝试自动重连...")
                await asyncio.sleep(5)

    async def close(self):
        self.is_running = False
        logger.info("🛑 WebSocket 服务已平滑关闭。")


ws_client = WSClient()