# hour.py
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from sqlalchemy import text
from database import AsyncSessionLocal

tz_beijing = ZoneInfo("Asia/Shanghai")


# -------------------- 当天日线（早8点算起）最新累计涨跌幅 TOP3 --------------------
async def get_daily_rise_fall_top3():
    now_beijing = datetime.now(tz_beijing)

    # 1. 计算当前时间属于哪一个“早8点周期”
    day_start_beijing = datetime(now_beijing.year, now_beijing.month, now_beijing.day, 8, 0, 0, tzinfo=tz_beijing)
    if now_beijing < day_start_beijing:
        day_start_beijing = day_start_beijing - timedelta(days=1)

    # 🌟 【核心修复】显式将北京时间转换为 UTC 时间，与爬虫存入数据库的时区完全对齐
    day_start_utc = day_start_beijing.astimezone(timezone.utc)

    async with AsyncSessionLocal() as sess:
        # 涨幅前三
        rise_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1d'
              AND timestamp = :day_start
            ORDER BY change_percent DESC
            LIMIT 3
        """), {"day_start": day_start_utc})

        # 跌幅前三
        fall_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1d'
              AND timestamp = :day_start
            ORDER BY change_percent ASC
            LIMIT 3
        """), {"day_start": day_start_utc})

        return rise_res.all(), fall_res.all()


# -------------------- 过去1小时内（固定整点区间）涨跌幅 TOP3 --------------------
async def get_hourly_rise_fall_top3():
    now_beijing = datetime.now(tz_beijing)

    # 🌟 【核心修复】不再使用动态滑动的 NOW() - 1小时
    # 锁定为上一小时的整点区间。例如 12:01 运行，统计的就是 11:00:00 到 12:00:00 之间
    current_hour_beijing = now_beijing.replace(minute=0, second=0, microsecond=0)
    hour_start_beijing = current_hour_beijing - timedelta(hours=1)
    hour_end_beijing = current_hour_beijing

    # 转换成 UTC 时区传入数据库查询
    hour_start_utc = hour_start_beijing.astimezone(timezone.utc)
    hour_end_utc = hour_end_beijing.astimezone(timezone.utc)

    async with AsyncSessionLocal() as sess:
        # 1小时周期 - 涨幅前三
        rise_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1h'
              AND timestamp >= :hour_start
              AND timestamp < :hour_end
            ORDER BY change_percent DESC
            LIMIT 3
        """), {"hour_start": hour_start_utc, "hour_end": hour_end_utc})

        # 1小时周期 - 跌幅前三
        fall_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1h'
              AND timestamp >= :hour_start
              AND timestamp < :hour_end
            ORDER BY change_percent ASC
            LIMIT 3
        """), {"hour_start": hour_start_utc, "hour_end": hour_end_utc})

        return rise_res.all(), fall_res.all()


# -------------------- 组装整点邮件内容 --------------------
async def build_hourly_email_content():
    daily_rise, daily_fall = await get_daily_rise_fall_top3()
    hourly_rise, hourly_fall = await get_hourly_rise_fall_top3()

    now_str = datetime.now(tz_beijing).strftime("%Y-%m-%d %H:%M:%S")
    content = f"<h3>整点报告（{now_str}）</h3>"

    # 今日日线 - 涨幅前三
    content += "<h4>今日日线（08:00 起）- 涨幅 TOP3</h4><ul>"
    for item in daily_rise:
        content += f"<li>{item.exchange} {item.symbol} | 涨跌幅：{item.change_percent:.2f}%</li>"
    content += "</ul>"

    # 今日日线 - 跌幅前三
    content += "<h4>今日日线（08:00 起）- 跌幅 TOP3</h4><ul>"
    for item in daily_fall:
        content += f"<li>{item.exchange} {item.symbol} | 涨跌幅：{item.change_percent:.2f}%</li>"
    content += "</ul>"

    # 过去1小时 - 涨幅前三
    content += "<h4>过去1小时整点区间 - 涨幅 TOP3</h4><ul>"
    for item in hourly_rise:
        # 转换显示时间为北京时间更直观
        ts_bj = item.timestamp.astimezone(tz_beijing).strftime("%H:%M")
        content += f"<li>{item.exchange} {item.symbol} | 时间:{ts_bj} | 涨幅：{item.change_percent:.2f}%</li>"
    content += "</ul>"

    # 过去1小时 - 跌幅前三
    content += "<h4>过去1小时整点区间 - 跌幅 TOP3</h4><ul>"
    for item in hourly_fall:
        ts_bj = item.timestamp.astimezone(tz_beijing).strftime("%H:%M")
        content += f"<li>{item.exchange} {item.symbol} | 时间:{ts_bj} | 跌幅：{item.change_percent:.2f}%</li>"
    content += "</ul>"

    return content