import asyncio
import logging
from logging.handlers import RotatingFileHandler
from database import AsyncSessionLocal, create_tables, KlineData
from crawler import CryptoCrawler
from config import Config
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from sqlalchemy.dialects.postgresql import insert
from email_sender import send_email_report
from data_stat import get_rise_top3, get_fall_top3, build_mail_content
from strategies.init import run_all_strategies

# ======================== 关闭数据库刷屏日志 ========================
logging.getLogger('sqlalchemy').setLevel(logging.CRITICAL)
logging.getLogger('sqlalchemy.engine').setLevel(logging.CRITICAL)

# ======================== 日志配置 ========================
file_handler = RotatingFileHandler(
    "crypto_monitor.log",
    maxBytes=50 * 1024 * 1024,
    backupCount=5,
    encoding="utf-8"
)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[file_handler, logging.StreamHandler()]
)


async def job():
    logging.info("开始执行任务 → 爬取K线数据")
    crawler = CryptoCrawler()
    await crawler.init_exchanges()

    tasks = []
    for ex in Config.EXCHANGES:
        symbols = Config.SYMBOLS[ex]
        for symbol in symbols:
            for tf in Config.TIMEFRAMES:
                tasks.append(crawler.fetch_kline(ex, symbol, tf, Config.LIMIT))

    all_data = await asyncio.gather(*tasks)
    await crawler.close()

    kline_list = []
    for data in all_data:
        kline_list.extend(data)

    if not kline_list:
        logging.warning("未获取到任何K线数据")
        return

    # ======================== 安全入库（支持存在则更新 Upsert） ========================
    try:
        async with AsyncSessionLocal() as sess:
            for item in kline_list:
                data = {
                    "exchange": item["exchange"],
                    "symbol": item["symbol"],
                    "timestamp": item["timestamp"],
                    "open": item["open"],
                    "high": item["high"],
                    "low": item["low"],
                    "close": item["close"],
                    "change_percent": item["change_percent"],
                    "timeframe": item["timeframe"],
                }

                # 1. 创建基础插入语句
                stmt = insert(KlineData).values(data)

                # 2. 📢 修复点 2：这里直接传纯字典，不经过任何多余的函数包裹
                upsert_stmt = stmt.on_conflict_do_update(
                    index_elements=["exchange", "symbol", "timestamp", "timeframe"],
                    set_={
                        "open": stmt.excluded.open,
                        "high": stmt.excluded.high,
                        "low": stmt.excluded.low,
                        "close": stmt.excluded.close,
                        "change_percent": stmt.excluded.change_percent
                    }
                )

                # 3. 执行 Upsert 语句
                await sess.execute(upsert_stmt)

            await sess.commit()
        logging.info(f"✅ 数据入库完成（最新数据已自动覆盖更新）：{len(kline_list)} 条")
    except Exception as e:
        logging.error(f"❌ 入库失败：{str(e)}")
        return

    # ======================== 统计 & 发邮件 ========================
    try:
        top_rise_dict = {}
        top_fall_dict = {}
        for tf in Config.TIMEFRAMES:
            top_rise = await get_rise_top3(tf)
            top_fall = await get_fall_top3(tf)
            top_rise_dict[tf] = top_rise
            top_fall_dict[tf] = top_fall

        content = build_mail_content(top_rise_dict, top_fall_dict)
        send_email_report("📈 虚拟货币涨跌TOP报告", content)
        logging.info("✅ 报告邮件发送成功")
    except Exception as e:
        logging.warning(f"❌ 报告邮件发送失败：{e}")

    # ======================== 策略扫描 ========================
    logging.info("开始执行策略扫描...")
    for ex in Config.EXCHANGES:
        symbols = Config.SYMBOLS[ex]
        for symbol in symbols:
            try:
                # 运行该币种下的所有策略
                hits = await run_all_strategies(ex, symbol)

                # 如果有策略被触发
                if hits:
                    logging.info(f"🔥【策略触发成功】交易所: {ex} | 币种: {symbol} | 触发策略列表: {hits}")

            except Exception as e:
                logging.error(f"❌ 策略执行异常 {ex} {symbol}：{str(e)}", exc_info=True)

    logging.info("✅ 本次任务全部执行完成\n")


# ======================== 定时任务 ========================
def start_scheduler(interval_minutes: int = 5):
    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        job,
        "cron",
        minute=f"*/{interval_minutes}",
        misfire_grace_time=300,
        max_instances=1
    )
    scheduler.start()
    logging.info(f"✅ 定时任务已启动：每 {interval_minutes} 分钟执行一次")


# ======================== 启动校验 ========================
def validate_config():
    for ex in Config.EXCHANGES:
        if ex not in Config.SYMBOLS:
            raise Exception(f"配置错误：交易所 {ex} 没有交易对")


# ======================== 主入口 ========================
async def main():
    validate_config()
    await create_tables()
    start_scheduler(5)
    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("程序退出")
    except Exception as e:
        logging.critical(f"程序崩溃：{e}", exc_info=True)