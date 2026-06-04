import asyncio
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timedelta
from sqlalchemy import delete

# 从你的 database 模块中引入模型和基础组件
from database import AsyncSessionLocal, create_tables, KlineData, RealtimePrice, StrategySignal
from crawler import CryptoCrawler
from config import Config
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy.dialects.postgresql import insert
from email_sender import send_email_report
from hour import build_hourly_email_content

# 确保路径正确
try:
    from strategies.init import run_all_strategies
except ImportError:
    async def run_all_strategies(ex, symbol):
        return []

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

# 🌟 全局唯一化 Crawler 实例，防止频繁建立/销毁连结导致网络握手失败
crawler_instance = CryptoCrawler()


def get_hourly_to_emails():
    """安全读取整点大盘报表的收件人列表"""
    emails = getattr(Config, "TO_EMAIL_HOURLY", [])
    if isinstance(emails, list):
        return [str(e).strip() for e in emails if str(e).strip()]
    return [e.strip() for e in str(emails).split(",") if e.strip()]


# ======================== 任务 1：5分钟K线爬取 ========================
async def job():
    logging.info("开始执行任务 → 爬取并同步K线数据...")
    if not crawler_instance.exchanges:
        await crawler_instance.init_exchanges()

    all_tasks = []
    for ex in Config.EXCHANGES:
        symbols = Config.SYMBOLS.get(ex, [])
        for symbol in symbols:
            for tf in Config.TIMEFRAMES:
                all_tasks.append((ex, symbol, tf))

    all_data = []
    batch_size = 20
    for i in range(0, len(all_tasks), batch_size):
        batch = all_tasks[i:i + batch_size]
        sub_tasks = [crawler_instance.fetch_kline(ex, symbol, tf, Config.LIMIT) for ex, symbol, tf in batch]
        results = await asyncio.gather(*sub_tasks, return_exceptions=True)
        for res in results:
            if res and isinstance(res, list):
                all_data.append(res)
        await asyncio.sleep(0.2)

    kline_list = []
    for data in all_data:
        kline_list.extend(data)

    if not kline_list:
        logging.warning("❌ 本轮未同步到任何有效K线数据")
        return

    try:
        async with AsyncSessionLocal() as sess:
            for item in kline_list:
                stmt = insert(KlineData).values({
                    "exchange": item["exchange"],
                    "symbol": item["symbol"],
                    "timestamp": item["timestamp"],
                    "open": item["open"],
                    "high": item["high"],
                    "low": item["low"],
                    "close": item["close"],
                    "change_percent": item["change_percent"],
                    "timeframe": item["timeframe"],
                })
                upsert_stmt = stmt.on_conflict_do_update(
                    constraint="uix_kline_unique",  # 使用数据库预设的唯一约束名称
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
        logging.info(f"✅ K线历史主数据入库对齐完成：{len(kline_list)} 条")
    except Exception as e:
        logging.error(f"❌ K线同步入库发生严重故障: {str(e)}", exc_info=True)


# ======================== 任务 2：20秒高频价格监控及策略扫描 ========================
async def realtime_price_job():
    logging.info("🚀 20秒高频实时价格监控及策略秒级扫描协程已独立启动")
    if not crawler_instance.exchanges:
        await crawler_instance.init_exchanges()

    while True:
        start_time = asyncio.get_event_loop().time()
        try:
            all_symbols = []
            for ex in Config.EXCHANGES:
                for symbol in Config.SYMBOLS.get(ex, []):
                    all_symbols.append((ex, symbol))

            results = []
            batch_size = 30
            for i in range(0, len(all_symbols), batch_size):
                batch = all_symbols[i:i + batch_size]
                sub_tasks = [crawler_instance.fetch_realtime_price(ex, symbol) for ex, symbol in batch]
                batch_res = await asyncio.gather(*sub_tasks, return_exceptions=True)
                for br in batch_res:
                    if br and isinstance(br, dict):
                        results.append(br)
                await asyncio.sleep(0.1)

            # 🌟 核心调优：采用 Upsert 覆盖机制写入实时价，防止几百万流水撑爆 PostgreSQL 导致查询卡死
            if results:
                async with AsyncSessionLocal() as sess:
                    for res in results:
                        stmt = insert(RealtimePrice).values(
                            exchange=res["exchange"],
                            symbol=res["symbol"],
                            price=res["price"],
                            timestamp=res["timestamp"]
                        )
                        upsert_price = stmt.on_conflict_do_update(
                            index_elements=["exchange", "symbol"],
                            set_={
                                "price": stmt.excluded.price,
                                "timestamp": stmt.excluded.timestamp
                            }
                        )
                        await sess.execute(upsert_price)
                    await sess.commit()

            # 🌟 0延迟发信精髓：实时价格刷完，当场紧接着触发具体的策略文件检测！
            for ex in Config.EXCHANGES:
                for symbol in Config.SYMBOLS.get(ex, []):
                    try:
                        # 只要当前币种在策略文件中符合5大条件，策略底层会在当场【立刻单独发送】高颜值的HTML邮件！
                        hits = await run_all_strategies(ex, symbol)
                        if hits:
                            logging.info(f"🔥【策略触发捕捉成功】{ex} | {symbol} | {hits}")
                    except Exception as e:
                        logging.error(f"❌ 高频实时策略逻辑执行异常 {ex} {symbol}：{str(e)}")

        except Exception as e:
            logging.error(f"❌ 高频实时循环扫描出现故障: {e}", exc_info=True)

        elapsed = asyncio.get_event_loop().time() - start_time
        await asyncio.sleep(max(0.1, 20.0 - elapsed))


# ======================== 任务 3：整点报告（带30s并发避让机制） ========================
async def hourly_report_job():
    logging.info("⏰ 收到整点大盘报表触发信号，开始等待 30 秒以错开爬虫并发...")
    await asyncio.sleep(30)

    logging.info("⏰ 延迟等待结束，开始构建整点大盘多周期数据报表...")
    try:
        hourly_content = await build_hourly_email_content()
        to_emails = get_hourly_to_emails()
        send_email_report("🔔 虚拟货币小时级涨跌报告", hourly_content, to_emails=to_emails)
        logging.info("✅ 小时级报告邮件分发成功")
    except Exception as e:
        logging.error(f"❌ 小时级大盘邮件构建或发送失败：{str(e)}", exc_info=True)


# ======================== 任务 4：数据维护清理逻辑 ========================
async def auto_clean_old_data_job():
    logging.info("🧹 开始清理数据库历史沉淀 → 剔除 2 天前的旧流水记录")
    try:
        two_days_ago = datetime.utcnow() - timedelta(days=2)

        async with AsyncSessionLocal() as sess:
            # 清理 20秒价格表的旧记录（已改写为 Upsert 覆盖后，此项主要清除之前未优化前的残存数据）
            stmt_price = delete(RealtimePrice).where(RealtimePrice.timestamp < two_days_ago)
            await sess.execute(stmt_price)

            # 清理策略触发历史信号表（StrategySignal）
            stmt_signal = delete(StrategySignal).where(StrategySignal.triggered_at < two_days_ago)
            await sess.execute(stmt_signal)

            await sess.commit()
            logging.info(f"✅ 自动维护清理完成！旧的记录已成功删除。")
    except Exception as e:
        logging.error(f"❌ 数据库自动清理维护作业失败：{str(e)}", exc_info=True)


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
    scheduler.add_job(
        hourly_report_job,
        "cron",
        minute="0",
        misfire_grace_time=300,
        max_instances=1
    )
    scheduler.add_job(
        auto_clean_old_data_job,
        "cron",
        hour="3",
        minute="0",
        misfire_grace_time=600,
        max_instances=1
    )

    scheduler.start()
    logging.info(f"✅ APScheduler 定时引擎启动成功：K线频率为 {interval_minutes}分钟/次，大盘整点报告已对齐。")


def validate_config():
    for ex in Config.EXCHANGES:
        if ex not in Config.SYMBOLS:
            raise Exception(f"配置验证错误: 启用了交易所 '{ex}' 但未在其对应的 SYMBOLS 中设定需要监控的品种")


# ======================== 主入口程序 ========================
async def main():
    validate_config()
    await create_tables()
    start_scheduler(5)

    # 将 20 秒高频抓取与扫描任务独立挂载至后台任务协程中运行
    asyncio.create_task(realtime_price_job())

    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("程序已被用户手动终止退出。")
    except Exception as e:
        logging.critical(f"主运行程序发生致命崩溃：{e}", exc_info=True)