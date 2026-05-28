from sqlalchemy import text
from database import AsyncSessionLocal
from datetime import datetime, timezone, timedelta


async def get_rise_top3(timeframe: str = '1h'):
    """获取最近1小时内，指定周期(timeframe)下涨幅前三的K线"""
    # 计算当前时间往前推 1 小时的时间点（带 UTC 时区，与爬虫写入的时区保持一致）
    one_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)

    async with AsyncSessionLocal() as sess:
        res = await sess.execute(
            text("""
                SELECT exchange, symbol, timestamp, open, close, change_percent
                FROM kline_data
                WHERE timeframe = :timeframe 
                  AND timestamp >= :one_hour_ago
                ORDER BY change_percent DESC
                LIMIT 3
            """),
            {
                'timeframe': timeframe,
                'one_hour_ago': one_hour_ago
            }
        )
        return res.all()


async def get_fall_top3(timeframe: str = '1h'):
    """获取最近1小时内，指定周期(timeframe)下跌幅前三的K线"""
    # 计算当前时间往前推 1 小时的时间点
    one_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)

    async with AsyncSessionLocal() as sess:
        res = await sess.execute(
            text("""
                SELECT exchange, symbol, timestamp, open, close, change_percent
                FROM kline_data
                WHERE timeframe = :timeframe 
                  AND timestamp >= :one_hour_ago
                ORDER BY change_percent ASC
                LIMIT 3
            """),
            {
                'timeframe': timeframe,
                'one_hour_ago': one_hour_ago
            }
        )
        return res.all()


def build_mail_content(top_rise_dict, top_fall_dict) -> str:
    """拼接多周期邮件正文：key=周期，value=TOP3数据"""
    content = "📈 虚拟货币最近1小时内多周期涨跌报告\n\n"
    for timeframe in sorted(top_rise_dict.keys()):
        content += f"===== {timeframe} 周期 (最近1小时内数据) =====\n"
        content += "涨幅 TOP3：\n"
        top_rise = top_rise_dict[timeframe]

        if not top_rise:
            content += "  (暂无该周期数据)\n"
        for idx, row in enumerate(top_rise, 1):
            # row.timestamp 转换为本地时间展示会更直观，这里保持原样输出
            content += f"  {idx}. 交易所:{row.exchange} | 币种:{row.symbol} | 时间:{row.timestamp.strftime('%M:%S')} | 涨幅:{row.change_percent}%\n"

        content += "\n跌幅 TOP3：\n"
        top_fall = top_fall_dict[timeframe]
        if not top_fall:
            content += "  (暂无该周期数据)\n"
        for idx, row in enumerate(top_fall, 1):
            content += f"  {idx}. 交易所:{row.exchange} | 币种:{row.symbol} | 时间:{row.timestamp.strftime('%M:%S')} | 跌幅:{row.change_percent}%\n"
        content += "\n"

    return content