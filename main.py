import asyncio
import logging
from logging.handlers import RotatingFileHandler
from database import AsyncSessionLocal, create_tables, KlineData, RealtimePrice  # 📢 引入了新表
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


# ======================== 任务 1：原有的5分钟K线爬取 + 策略扫描 ========================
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
                stmt = insert(KlineData).values(data)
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
                await sess.execute(upsert_stmt)
            await sess.commit()
        logging.info(f"✅ 数据入库完成（最新数据已自动覆盖更新）：{len(kline_list)} 条")
    except Exception as e:
        logging.error(f"❌ 入库失败：{str(e)}")
        return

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

    logging.info("开始执行策略扫描...")
    for ex in Config.EXCHANGES:
        symbols = Config.SYMBOLS[ex]
        for symbol in symbols:
            try:
                hits = await run_all_strategies(ex, symbol)
                if hits:
                    logging.info(f"🔥【策略触发成功】交易所: {ex} | 币种: {symbol} | 触发策略列表: {hits}")
            except Exception as e:
                logging.error(f"❌ 策略执行异常 {ex} {symbol}：{str(e)}", exc_info=True)

    logging.info("✅ 本次任务全部执行完成\n")


# ======================== 📢 任务 2：新增的20秒独立高频实时价格采集任务 ========================
async def realtime_price_job():
    logging.info("🚀 20秒高频实时价格监控协程已独立启动")
    crawler = CryptoCrawler()
    await crawler.init_exchanges()

    while True:
        try:
            start_time = asyncio.get_event_loop().time()
            tasks = []
            for ex in Config.EXCHANGES:
                for symbol in Config.SYMBOLS[ex]:
                    tasks.append(crawler.fetch_realtime_price(ex, symbol))

            # 并发抓取所有币种的最新Ticker价格
            results = await asyncio.gather(*tasks)

            # 批量写入数据库
            async with AsyncSessionLocal() as sess:
                inserted_count = 0
                for res in results:
                    if res:
                        db_row = RealtimePrice(
                            exchange=res["exchange"],
                            symbol=res["symbol"],
                            price=res["price"],
                            timestamp=res["timestamp"]
                        )
                        sess.add(db_row)
                        inserted_count += 1
                if inserted_count > 0:
                    await sess.commit()
                    # debug日志，防止频繁刷屏控制台
                    logging.debug(f"⚡ [20s高频] 成功记录 {inserted_count} 条实时报价流水")

        except Exception as e:
            logging.error(f"❌ 高频实时价格任务发生异常: {e}")

        # 💡 精准对齐时间：动态计算网络耗时，严格确保每隔 20 秒执行一次
        elapsed = asyncio.get_event_loop().time() - start_time
        await asyncio.sleep(max(0.1, 20.0 - elapsed))


# ======================== 任务 3：整点报告 ========================
async def hourly_report_job():
    logging.info("开始执行小时级报告任务")
    try:
        hourly_content = await build_hourly_email_content()
        send_email_report("🔔 虚拟货币小时级涨跌报告", hourly_content)
        logging.info("✅ 小时级报告邮件发送成功")
    except Exception as e:
        logging.error(f"❌ 小时级报告邮件发送失败：{str(e)}", exc_info=True)


# ======================== 💡 任务 4 (新增)：自动清理 2 天前的数据 ========================
async def auto_clean_old_data_job():
    logging.info("🧹 开始执行数据库清理任务 → 删除 2 天前的数据")
    try:
        # 1. 计算 2 天前的时间边界（UTC时间）
        two_days_ago = datetime.utcnow() - timedelta(days=2)

        async with AsyncSessionLocal() as sess:
            # 2. 清理 20秒高频价格表（RealtimePrice）
            # 注：如果你的 timestamp 字段在数据库中存的是秒级数字时间戳(float/int)，需要改成：
            # .where(RealtimePrice.timestamp < two_days_ago.timestamp())
            stmt_price = delete(RealtimePrice).where(RealtimePrice.timestamp < two_days_ago)
            res_price = await sess.execute(stmt_price)

            # 3. 清理策略触发历史信号表（StrategySignal）
            # 注：此处判定依赖于你的模型中字段名叫 `triggered_at`。如果是秒级数字时间戳请进行同上转换。
            stmt_signal = delete(StrategySignal).where(StrategySignal.triggered_at < two_days_ago)
            res_signal = await sess.execute(stmt_signal)

            await sess.commit()
            logging.info(f"✅ 自动清理完成！成功剔除了 2 天之前的历史流水与策略信号。")

    except Exception as e:
        logging.error(f"❌ 自动清理历史数据失败：{str(e)}", exc_info=True)


# ======================== 定时任务调度配置 ========================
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


def validate_config():
    for ex in Config.EXCHANGES:
        if ex not in Config.SYMBOLS:
            raise Exception(f"配置错误：交易所 {ex} 没有交易对")


# ======================== 主入口 ========================
async def main():
    validate_config()
    # 1. 自动同步新表结构（在PostgreSQL中建立realtime_price表）
    await create_tables()

    # 2. 启动每5分钟一次的传统大任务
    start_scheduler(5)

    # 3. 📢 核心注入：在后台并发拉起独立的20秒高频监控死循环
    asyncio.create_task(realtime_price_job())

    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("程序退出")
    except Exception as e:
        logging.critical(f"程序崩溃：{e}", exc_info=True)