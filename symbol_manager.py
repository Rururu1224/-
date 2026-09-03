import asyncio
import logging
from typing import Dict, Set
import ccxt.async_support as ccxt
from config import Config
from event_bus import event_bus

logger = logging.getLogger(__name__)


class SymbolManager:
    """币种生命周期管理器：负责上新与下架的动态感知"""

    def __init__(self):
        self.active_symbols: Dict[str, Set[str]] = {}
        self.exchanges = {}

    async def init(self):
        raw_proxy = getattr(Config, "AIOHTTP_PROXY", None) or getattr(Config, "PROXY", None)
        if isinstance(raw_proxy, dict):
            proxy_url = raw_proxy.get("http") or raw_proxy.get("https") or "http://127.0.0.1:7890"
        else:
            proxy_url = str(raw_proxy) if raw_proxy else "http://127.0.0.1:7890"

        for ex_id in Config.EXCHANGES:
            ex_cls = getattr(ccxt, ex_id)
            self.exchanges[ex_id] = ex_cls({
                "enableRateLimit": True,
                "timeout": 15000,
                "aiohttp_proxy": proxy_url,
            })
            self.active_symbols[ex_id] = set()

    async def fetch_active_markets(self, ex_id: str) -> Set[str]:
        """获取交易所当前所有活跃的 USDT 现货/永续合约交易对"""
        try:
            ex = self.exchanges[ex_id]
            markets = await ex.load_markets(True)

            valid_symbols = set()
            for symbol, market in markets.items():
                if market.get('active', True) and market.get('quote') == 'USDT' and market.get('spot', True):
                    valid_symbols.add(symbol)
            return valid_symbols
        except Exception as e:
            logger.error(f"❌ 获取 {ex_id} 市场元数据失败: {e}")
            return set()

    async def check_symbol_changes_job(self):
        """定时检查上新与下架的巡检任务"""
        logger.info("🔍 开始巡检全网交易所币种上新/下架状态...")
        for ex_id in Config.EXCHANGES:
            latest_symbols = await self.fetch_active_markets(ex_id)
            if not latest_symbols:
                continue

            current_symbols = self.active_symbols.get(ex_id, set())

            # 1. 发现新上架币种
            new_listed = latest_symbols - current_symbols
            if new_listed and len(current_symbols) > 0:
                logger.info(f"🔥【币种上新提醒】{ex_id} 监测到新币上架: {new_listed}")
                for symbol in new_listed:
                    await event_bus.publish("symbol.listed", {
                        "exchange": ex_id,
                        "symbol": symbol
                    })

            # 2. 发现已下架币种
            delisted = current_symbols - latest_symbols
            if delisted:
                logger.warning(f"⚠️【币种下架提醒】{ex_id} 监测到币种下架: {delisted}")
                for symbol in delisted:
                    await event_bus.publish("symbol.delisted", {
                        "exchange": ex_id,
                        "symbol": symbol
                    })

            self.active_symbols[ex_id] = latest_symbols

    async def close(self):
        for ex in self.exchanges.values():
            await ex.close()


symbol_manager = SymbolManager()