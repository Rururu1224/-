# data_stat.py
from sqlalchemy import text
from database import AsyncSessionLocal
from datetime import datetime, timezone, timedelta

def get_fixed_one_hour_window():
    """获取上一个完整的静态1小时UTC时间窗口"""
    now_utc = datetime.now(timezone.utc)
    # 剥离分秒，锁定整点。例如 12:05:23 -> 12:00:00
    current_hour = now_utc.replace(minute=0, second=0, microsecond=0)
    start_time = current_hour - timedelta(hours=1)
    end_time = current_hour
    return start_time, end_time

async def get_rise_top3(timeframe: str = '1h'):
    """获取上一个完整小时内，指定周期下涨幅前三的K线"""
    start_time, end_time = get_fixed_one_hour_window()

    async with AsyncSessionLocal() as sess:
        res = await sess.execute(
            text("""
                SELECT exchange, symbol, timestamp, open, close, change_percent
                FROM kline_data
                WHERE timeframe = :timeframe 
                  AND timestamp >= :start_time
                  AND timestamp < :end_time
                ORDER BY change_percent DESC
                LIMIT 3
            """),
            {
                'timeframe': timeframe,
                'start_time': start_time,
                'end_time': end_time
            }
        )
        return res.all()


async def get_fall_top3(timeframe: str = '1h'):
    """获取上一个完整小时内，指定周期下跌幅前三的K线"""
    start_time, end_time = get_fixed_one_hour_window()

    async with AsyncSessionLocal() as sess:
        res = await sess.execute(
            text("""
                SELECT exchange, symbol, timestamp, open, close, change_percent
                FROM kline_data
                WHERE timeframe = :timeframe 
                  AND timestamp >= :start_time
                  AND timestamp < :end_time
                ORDER BY change_percent ASC
                LIMIT 3
            """),
            {
                'timeframe': timeframe,
                'start_time': start_time,
                'end_time': end_time
            }
        )
        return res.all()


def build_mail_content(top_rise_dict, top_fall_dict) -> str:
    """拼接多周期邮件正文：key=周期，value=TOP3数据"""
    content = "📈 虚拟货币上一个完整小时内多周期涨跌报告\n\n"
    for timeframe in sorted(top_rise_dict.keys()):
        content += f"===== {timeframe} 周期 (静态整点小时数据) =====\n"
        content += "涨幅 TOP3：\n"
        top_rise = top_rise_dict[timeframe]

        if not top_rise:
            content += "  (暂无该周期数据)\n"
        for idx, row in enumerate(top_rise, 1):
            content += f"  {idx}. 交易所:{row.exchange} | 币种:{row.symbol} | K线时间:{row.timestamp.strftime('%H:%M')} | 涨幅:{row.change_percent}%\n"

        content += "\n跌幅 TOP3：\n"
        top_fall = top_fall_dict[timeframe]
        if not top_fall:
            content += "  (暂无该周期数据)\n"
        for idx, row in enumerate(top_fall, 1):
            content += f"  {idx}. 交易所:{row.exchange} | 币种:{row.symbol} | K线时间:{row.timestamp.strftime('%H:%M')} | 跌幅:{row.change_percent}%\n"
        content += "\n"
    return content