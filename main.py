import asyncio
import logging
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from config import Config
from crawler import CryptoCrawler
from database import AsyncSessionLocal, create_tables, KlineData
from sqlalchemy.dialects.postgresql import insert

# 事件总线与核心服务
from event_bus import event_bus
from listeners import register_event_listeners
from strategy_engine import register_strategy_listeners
from hour import build_hourly_email_content
from daily_summary_task import run_daily_strategy_summary
from core.store import store

# WebSocket 与币种生命周期管理器
from ws_client import ws_client
from symbol_manager import symbol_manager

# ==================== 配置全局日志 ====================
logger = logging.getLogger()
logger.setLevel(logging.INFO)

if not logger.handlers:
    formatter = logging.Formatter('%(asctime)s - [%(levelname)s] - %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

    # 1. 控制台输出
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    # 2. 文件输出
    file_handler = RotatingFileHandler('crypto_monitor.log', maxBytes=10 * 1024 * 1024, backupCount=5, encoding='utf-8')
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

logging.getLogger('sqlalchemy').setLevel(logging.CRITICAL)

crawler_instance = CryptoCrawler()


def get_hourly_to_emails():
    try:
        emails = getattr(Config, "TO_EMAIL_HOURLY", [])
        if isinstance(emails, list):
            return [str(e).strip() for e in emails if str(e).strip()]
        if isinstance(emails, str):
            return [e.strip() for e in emails.replace("，", ",").split(",") if e.strip()]
    except Exception as e:
        logging.error(f"❌ 动态解析小时级邮件收件人失败: {e}")
    return []


# ======================== 任务 1：1分钟/小时级 K线抓取（落库+更新内存） ========================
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
        return

    # 1. 更新内存 DataStore 的 K线缓存
    kline_grouped = {}
    for item in kline_list:
        group_key = (item["exchange"], item["symbol"], item["timeframe"])
        if group_key not in kline_grouped:
            kline_grouped[group_key] = []
        kline_grouped[group_key].append(item)

    for (ex, sym, tf), klines in kline_grouped.items():
        await store.update_klines(ex, sym, tf, klines)

    # 2. 持久化至 PostgreSQL
    try:
        async with AsyncSessionLocal() as sess:
            mappings = [{
                "exchange": item["exchange"],
                "symbol": item["symbol"],
                "timestamp": item["timestamp"],
                "open": item["open"],
                "high": item["high"],
                "low": item["low"],
                "close": item["close"],
                "change_percent": item["change_percent"],
                "timeframe": item["timeframe"],
            } for item in kline_list]

            stmt = insert(KlineData)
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
            await sess.execute(upsert_stmt, mappings)
            await sess.commit()
    except Exception as e:
        logging.error(f"❌ K线同步入库异常: {str(e)}", exc_info=True)


# ======================== 任务 2：整点报告任务 ========================
async def hourly_report_job():
    logging.info("⏰ 触发整点大盘多周期数据报表构建...")
    try:
        hourly_content = await build_hourly_email_content()
        to_emails = get_hourly_to_emails()

        if hourly_content and to_emails:
            await event_bus.publish("notification.email", {
                "subject": "🔔 虚拟货币小时级涨跌报告",
                "content": hourly_content,
                "to_emails": to_emails
            })
    except Exception as e:
        logging.error(f"❌ 小时级大盘邮件构建失败：{str(e)}", exc_info=True)


# ======================== 任务 3：WebSocket 长连接常驻服务 ========================
async def start_ws_service(active_symbols: list):
    """挂载并常驻运行 WebSocket 推流服务，传入全量币种"""
    logging.info(f"⚡ 正在建立 WebSocket 毫秒级行情长连接 (共计 {len(active_symbols)} 个交易对)...")
    try:
        await ws_client.run_forever(active_symbols=active_symbols)
    except Exception as e:
        logging.critical(f"❌ WebSocket 运行遇到不可恢复的终止异常: {e}", exc_info=True)


# ======================== 调度与启动逻辑 ========================
def start_scheduler():
    tz_cn = timezone(timedelta(hours=8))
    scheduler = AsyncIOScheduler(timezone=tz_cn)

    # 1. K线定时落库任务
    scheduler.add_job(job, "cron", minute="*", misfire_grace_time=30, max_instances=1)

    # 2. 报表任务
    scheduler.add_job(hourly_report_job, "cron", minute="3", misfire_grace_time=300, max_instances=1)
    scheduler.add_job(run_daily_strategy_summary, "cron", hour="8", minute="0", misfire_grace_time=600, max_instances=1)

    # 3. 币种上下架自动巡检（每 10 分钟运行一次）
    scheduler.add_job(
        symbol_manager.check_symbol_changes_job,
        "interval",
        minutes=10,
        misfire_grace_time=60,
        max_instances=1
    )

    scheduler.start()


async def main():
    await create_tables()

    # 🌟【第一步】初始化 SymbolManager 并进行全网全量币种首次巡检
    logging.info("🔍 开始初始化币种管理器并巡检市场全量币种...")
    await symbol_manager.init()
    await symbol_manager.check_symbol_changes_job()

    # 🌟【第二步】提取巡检到的全量 USDT 交易对并同步更新 Config
    all_active_symbols = list(symbol_manager.active_symbols.get("binance", []))

    if all_active_symbols:
        Config.SYMBOLS["binance"] = all_active_symbols
        logging.info(f"✅ 全网巡检成功！共锁定币安 USDT 交易对 {len(all_active_symbols)} 个。")
    else:
        all_active_symbols = Config.SYMBOLS.get("binance", [])
        logging.warning(f"⚠️ 全网巡检未能获取币种，回退使用 binance.txt 默认配置 ({len(all_active_symbols)} 个)。")

    # 🌟【第三步】注册事件驱动系统的监听器并启动定时任务
    register_event_listeners()
    register_strategy_listeners()
    start_scheduler()

    # 🌟【第四步】将全量币种传递给 WebSocket 服务并挂载启动
    asyncio.create_task(start_ws_service(all_active_symbols))

    logging.info(f"🚀 工业级事件驱动 & WebSocket 监控系统成功启动，正在监控全场 {len(all_active_symbols)} 个币种！")

    stop_event = asyncio.Event()
    try:
        await stop_event.wait()
    finally:
        logging.info("🛑 系统正在安全关闭，释放网络连接资源...")
        await ws_client.close()
        await symbol_manager.close()


if __name__ == "__main__":
    asyncio.run(main())