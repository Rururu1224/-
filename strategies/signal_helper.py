from database import AsyncSessionLocal, StrategySignal
from email_sender import send_email_report
from datetime import datetime, timezone
import asyncio

async def save_signal(exchange: str, symbol: str, strategy_name: str, price: float):
    async with AsyncSessionLocal() as sess:
        sig = StrategySignal(
            exchange=exchange,
            symbol=symbol,
            strategy_name=strategy_name,
            price=price,
            triggered_at=datetime.now(timezone.utc)
        )
        sess.add(sig)
        await sess.commit()

async def send_signal_email(exchange: str, symbol: str, strategy_name: str, price: float):
    subject = f"⚠️ 策略触发：{strategy_name} | {exchange} {symbol}"
    content = f"""
【策略触发提醒】
策略：{strategy_name}
交易所：{exchange}
币种：{symbol}
触发价格：{price:.4f}
触发时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    """
    await asyncio.to_thread(send_email_report, subject, content)