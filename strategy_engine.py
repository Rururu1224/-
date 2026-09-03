# strategy_engine.py
import logging
from event_bus import event_bus
from config import Config

try:
    from strategies.init import run_all_strategies
except ImportError:
    async def run_all_strategies(ex, symbol):
        return []


async def on_price_updated_strategy_handler(event_data: dict):
    # print(f"⚡ [收到WS实时价格] {event_data['symbol']}: {event_data['price']}")

    """当实时价格刷新时，自动触发策略计算"""
    exchange = event_data["exchange"]
    symbol = event_data["symbol"]

    try:
        # 纯从内存 store 中读取数据跑策略
        hits = await run_all_strategies(exchange, symbol)
        if hits:
            logging.info(f"🔥【策略触发捕捉成功】{exchange} | {symbol} | {hits}")

            # 产生信号后，向总线发布邮件发送请求
            await event_bus.publish("notification.email", {
                "subject": f"🚨 策略触发信号: {symbol}",
                "content": f"交易所: {exchange}\n币种: {symbol}\n触发策略: {hits}",
                "to_emails": getattr(Config, "TO_EMAIL_STRATEGY", [])
            })
    except Exception as e:
        logging.error(f"❌ 运行策略异常 {exchange} {symbol}: {e}")


def register_strategy_listeners():
    """注册策略引擎监听器"""
    event_bus.subscribe("price.updated", on_price_updated_strategy_handler)