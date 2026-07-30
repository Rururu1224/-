# daily_summary_task.py
import logging
from datetime import datetime, timedelta, timezone
from sqlalchemy import select
from database import AsyncSessionLocal, StrategySignal
from email_sender import send_email_report
from config import Config

logger = logging.getLogger(__name__)

def get_strategy_to_emails():
    """读取策略邮件收件人，和main逻辑统一"""
    try:
        emails = getattr(Config, "TO_EMAIL_STRATEGY", [])
        if isinstance(emails, list):
            return [str(e).strip() for e in emails if str(e).strip()]
        if isinstance(emails, str):
            return [e.strip() for e in emails.replace("，", ",").split(",") if e.strip()]
    except Exception as e:
        logger.error(f"读取策略收件人失败: {e}")
    return []

async def run_daily_strategy_summary():
    """每日8点统计前一日08:00 ~ 今日08:00策略信号汇总并发送邮件"""
    target_emails = get_strategy_to_emails()
    if not target_emails:
        logger.warning("TO_EMAIL_STRATEGY 未配置，跳过每日汇总邮件")
        return

    # 北京时间时区
    tz_cn = timezone(timedelta(hours=8))
    now_cn = datetime.now(tz_cn)
    end_cn = now_cn
    start_cn = end_cn - timedelta(days=1)
    # 转UTC存入数据库对比
    start_utc = start_cn.astimezone(timezone.utc)
    end_utc = end_cn.astimezone(timezone.utc)

    # 查询区间内所有策略信号（修复：Strategy → StrategySignal）
    async with AsyncSessionLocal() as sess:
        stmt = (
            select(StrategySignal)
            .where(StrategySignal.triggered_at >= start_utc, StrategySignal.triggered_at < end_utc)
            .order_by(StrategySignal.strategy_name, StrategySignal.triggered_at.desc())
        )
        res = await sess.execute(stmt)
        all_signals = res.scalars().all()

    # 分组统计
    total_count = len(all_signals)
    group_data = {}
    for sig in all_signals:
        s_name = sig.strategy_name
        if s_name not in group_data:
            group_data[s_name] = {"count": 0, "records": []}
        group_data[s_name]["count"] += 1
        # 转换北京时间
        sig_cn_time = sig.triggered_at.astimezone(tz_cn).strftime("%Y-%m-%d %H:%M:%S")
        # 修复变量名 sig_cn → sig_cn_time
        group_data[s_name]["records"].append(f"{sig_cn_time} | {sig.symbol}")

    # 组装HTML邮件
    subject = f"📅 每日策略信号汇总 {start_cn.strftime('%m-%d')} ~ {end_cn.strftime('%m-%d')} 总计{total_count}条"
    html = f"""
<div style="font-family:Arial;max-width:700px;margin:0 auto;border:1px solid #ddd;border-radius:8px;padding:20px;background:#f8f9fa;">
    <h2 style="color:#2563eb;border-bottom:1px solid #ccc;padding-bottom:10;">量化策略24小时触发汇总报告</h2>
    <p>统计时段：{start_cn.strftime('%Y-%m-%d 08:00')} 至 {end_cn.strftime('%Y-%m-%d 08:00')}</p>
    <p style="font-size:16px;font-weight:bold;color:#dc2626;">24小时总触发信号：{total_count} 条</p>
"""
    if total_count == 0:
        html += """
<div style="margin-top:20px;padding:15px;border:1px dashed #aaa;text-align:center;color:#666;">
过去24小时无任何策略触发记录
</div>
"""
    else:
        html += """
<table width="100%" border="1" cellpadding="8" cellspacing="0" style="margin-top:20px;border-collapse:collapse;">
<tr bgcolor="#eff6ff">
<th>策略名称</th>
<th>触发次数</th>
<th>触发明细（时间｜币种）</th>
</tr>
"""
        for strat_name, info in group_data.items():
            record_text = "<br>".join(info["records"])
            html += f"""
<tr>
<td>{strat_name}</td>
<td>{info["count"]}</td>
<td>{record_text}</td>
</tr>
"""
        html += "</table>"
    html += """
<p style="margin-top:30px;color:#888;font-size:12px;text-align:center;">系统自动每日8点生成，请勿直接回复</p>
</div>
"""
    # 发送邮件
    send_email_report(subject, html, to_emails=target_emails)
    logger.info(f"✅ 每日策略汇总邮件已发送，收件人：{target_emails}")