# hour.py
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import logging
from sqlalchemy import text
from database import AsyncSessionLocal
from config import Config

tz_beijing = ZoneInfo("Asia/Shanghai")


# -------------------- 🔍 核心监测数量哨兵函数（集成95%容错版） --------------------
async def is_database_kline_fully_closed(target_hour_bj) -> bool:
    """
    监测目标整点的 1h K线在数据库中是否已经【大面积同步完成并趋于定型】。
    """
    active_symbols = Config.SYMBOLS.get("binance", [])
    if not active_symbols:
        logging.error("❌ 配置中未找到 binance 的监控币种列表！")
        return False

    target_hour_utc = target_hour_bj.astimezone(timezone.utc)

    async with AsyncSessionLocal() as sess:
        sql = text("""
            SELECT COUNT(id) as recorded_count 
            FROM kline_data 
            WHERE timeframe = '1h' 
              AND timestamp = :target_time
              AND symbol = ANY(:symbols)
        """)

        result = await sess.execute(sql, {
            "target_time": target_hour_utc,
            "symbols": list(active_symbols)
        })
        row = result.fetchone()
        recorded_count = row.recorded_count if row else 0

        # 🎯 【95% 容错率优化】：允许最多 5% 的网络丢包或币种下架容错
        threshold = int(len(active_symbols) * 0.95)

        if recorded_count < threshold:
            logging.warning(
                f"⏳ [数据未锁死] 目标整点 {target_hour_bj.strftime('%H:%M')} 安全放行门槛为 {threshold} 个币，"
                f"数据库当前实际仅有 {recorded_count}/{len(active_symbols)}。数据缺失较多，暂缓放行。"
            )
            return False

        logging.info(f"✅ [数据已封印] 目标小时币种就绪数达标 ({recorded_count}/{len(active_symbols)})，通过数量排查，放行报表。")
        return True


# -------------------- 过去1小时整点K线排序（等值精准版） --------------------
async def get_hourly_rise_fall_top3(target_hour_bj):
    target_hour_utc = target_hour_bj.astimezone(timezone.utc)

    async with AsyncSessionLocal() as sess:
        rise_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1h' 
              AND timestamp = :target_time
            ORDER BY change_percent DESC 
            LIMIT 3
        """), {"target_time": target_hour_utc})

        fall_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1h' 
              AND timestamp = :target_time
            ORDER BY change_percent ASC 
            LIMIT 3
        """), {"target_time": target_hour_utc})

        return rise_res.all(), fall_res.all()


# -------------------- 当天日线（早8点算起）最新静态累计涨跌幅 TOP3 --------------------
async def get_daily_rise_fall_top3():
    now_beijing = datetime.now(tz_beijing)

    day_start_beijing = datetime(now_beijing.year, now_beijing.month, now_beijing.day, 8, 0, 0, tzinfo=tz_beijing)
    if now_beijing < day_start_beijing:
        day_start_beijing = day_start_beijing - timedelta(days=1)

    day_start_utc = day_start_beijing.astimezone(timezone.utc)

    async with AsyncSessionLocal() as sess:
        rise_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1d'
              AND timestamp = :day_start
            ORDER BY change_percent DESC
            LIMIT 3
        """), {"day_start": day_start_utc})

        fall_res = await sess.execute(text("""
            SELECT exchange, symbol, timestamp, open, close, change_percent
            FROM kline_data
            WHERE timeframe = '1d'
              AND timestamp = :day_start
            ORDER BY change_percent ASC
            LIMIT 3
        """), {"day_start": day_start_utc})

        return rise_res.all(), fall_res.all()


# -------------------- 核心放行邮件内容组装阀 --------------------
async def build_hourly_email_content():
    """
    负责进行闭环安全校验：
    只有当上一小时的K线在数据库中完整定型才返回 HTML 内容；
    在第 5 分钟时强制开闸，不再进行任何数量拦截。
    """
    now_beijing = datetime.now(tz_beijing)

    current_hour_beijing = now_beijing.replace(minute=0, second=0, microsecond=0)
    target_hour_beijing = current_hour_beijing - timedelta(hours=1)

    # 🛑 核心关卡：判定是否数齐
    is_ready = await is_database_kline_fully_closed(target_hour_beijing)

    if not is_ready:
        # 💡 【第5分钟强发兜底逻辑】：如果是第 5 分钟触发的轮询，强制通过，不触发下方的阻断返回
        if now_beijing.minute == 5:
            logging.warning("🚨 [哨兵最后大限强发] 已到第 5 分钟最后时限，虽然数据库数量未全齐，但解除锁定强行发信！")
        else:
            # 在第 3 或 第 4 分钟如果数不齐，依然返回 None，拦截发信并让系统等待下一分钟轮询重试
            return None

    # -------- 🏆 放行通过！开始从数据库提货进行 TOP3 静态排序并组装邮件 --------
    daily_rise, daily_fall = await get_daily_rise_fall_top3()
    hourly_rise, hourly_fall = await get_hourly_rise_fall_top3(target_hour_beijing)

    now_str = now_beijing.strftime("%Y-%m-%d %H:%M:%S")

    content = f"<h3>整点历史复盘静态报告（发送时间：{now_str}）</h3>"

    if is_ready:
        content += f"<p style='color:green; font-weight:bold;'>🔒 状态：本期大盘数据已成功通过 95% 闭环数量哨兵监测，属于 [高完备度封印] 状态。</p>"
    else:
        content += f"<p style='color:orange; font-weight:bold;'>🚨 状态：本期数据由于网络长尾在第5分钟未凑齐95%，已触发 [强行开闸兜底机制] 发送。</p>"

    # 今日日线 - 涨幅前三
    content += "<h4>今日日线（从今日08:00起累计）- 涨幅 TOP3</h4><ul>"
    if not daily_rise:
        content += "<li>(暂无该周期数据)</li>"
    for item in daily_rise:
        content += f"<li><b>{item.symbol}</b> | 涨跌幅：<span style='color:red;'>+{item.change_percent:.2f}%</span></li>"
    content += "</ul>"

    # 今日日线 - 跌幅前三
    content += "<h4>今日日线（从今日08:00起累计）- 跌幅 TOP3</h4><ul>"
    if not daily_fall:
        content += "<li>(暂无该周期数据)</li>"
    for item in daily_fall:
        content += f"<li><b>{item.symbol}</b> | 涨跌幅：<span style='color:green;'>{item.change_percent:.2f}%</span></li>"
    content += "</ul>"

    # 过去1小时 - 涨幅前三
    content += "<h4>上一个完整小时区间 - 最终涨幅 TOP3</h4><ul>"
    if not hourly_rise:
        content += "<li>(暂无该周期数据，请确认整点爬虫是否正常入库)</li>"
    for item in hourly_rise:
        start_bj = item.timestamp.astimezone(tz_beijing)
        end_bj = start_bj + timedelta(hours=1)
        time_range_str = f"{start_bj.strftime('%H:%M')} ~ {end_bj.strftime('%H:%M')}"
        content += f"<li><b>{item.symbol}</b> | 复盘区间: {time_range_str} | 最终变动：<span style='color:red;'>+{item.change_percent:.2f}%</span></li>"
    content += "</ul>"

    # 过去1小时 - 跌幅前三
    content += "<h4>上一个完整小时区间 - 最终跌幅 TOP3</h4><ul>"
    if not hourly_fall:
        content += "<li>(暂无该周期数据，请确认整点爬虫是否正常入库)</li>"
    for item in hourly_fall:
        start_bj = item.timestamp.astimezone(tz_beijing)
        end_bj = start_bj + timedelta(hours=1)
        time_range_str = f"{start_bj.strftime('%H:%M')} ~ {end_bj.strftime('%H:%M')}"
        content += f"<li><b>{item.symbol}</b> | 复盘区间: {time_range_str} | 最终变动：<span style='color:green;'>{item.change_percent:.2f}%</span></li>"
    content += "</ul>"

    return content