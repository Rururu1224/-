from database import AsyncSessionLocal, StrategySignal
from email_sender import send_email_report
from datetime import datetime, timezone
import asyncio
from config import Config

async def save_signal(exchange: str, symbol: str, strategy_name: str, price: float):
    """保存信号入库"""
    try:
        async with AsyncSessionLocal() as session:
            signal = StrategySignal(
                exchange=exchange,
                symbol=symbol,
                strategy_name=strategy_name,
                price=price,
                create_time=datetime.now(timezone.utc)
            )
            session.add(signal)
            await session.commit()
    except Exception:
        pass

async def send_signal_email(exchange: str, symbol: str, strategy_name: str, price: float):
    """
    策略邮件：交易所、币种、策略事件名称、触发价格、北京时间
    """
    now_cn = datetime.now().strftime("%Y-%m-%d %H:%M:%S UTC+8")
    subject = f"⚠️策略触发通知：{strategy_name} | {symbol}@{exchange}"

    html_content = f"""
<div style="background:#5966dd;padding:14px;text-align:center;color:#fff;font-size:22px;border-radius:10px;">
策略信号通知（多策略）
</div>
<p>触发时间：{now_cn}</p>

<h3>📌触发事件：{strategy_name}</h3>
<ul style="font-size:16px;line-height:2;">
    <li>交易所：{exchange}</li>
    <li>交易币种：{symbol}</li>
    <li>触发现价：${price:.6f}</li>
</ul>
"""
    # 发送至策略专属邮箱
    await asyncio.to_thread(send_email_report, subject, html_content, to_emails=Config.TO_EMAIL_STRATEGY)

async def save_and_send_signal(exchange: str, symbol: str, strategy_name: str, price: float):
    """统一入口：存库+发邮件"""
    await save_signal(exchange, symbol, strategy_name, price)
    await send_signal_email(exchange, symbol, strategy_name, price)