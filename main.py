# main.py
import asyncio
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timedelta, timezone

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

# 🌟 全局唯一化 Crawler 实例
crawler_instance = CryptoCrawler()


# ======================== 📬 收件人精准动态读取模块（完全不硬编码） ========================

def get_hourly_to_emails():
    """【纯动态对齐】安全读取整点大盘报表的收件人列表"""
    try:
        # 直接去 Config 类里拿已经加载并切分好的列表变量
        emails = getattr(Config, "TO_EMAIL_HOURLY", [])

        # 如果 config 里已经是切分好的列表，直接清洗空格后返回
        if isinstance(emails, list):
            return [str(e).strip() for e in emails if str(e).strip()]

        # 兼容以防万一在某些特殊环境下变成字符串的情况
        if isinstance(emails, str):
            return [e.strip() for e in emails.replace("，", ",").split(",") if e.strip()]

    except Exception as e:
        logging.error(f"❌ 动态解析小时级邮件收件人失败: {e}")
    return []


def get_strategy_to_emails():
    """【纯动态对齐】安全读取策略买卖信号警报的收件人列表"""
    try:
        # 直接去 Config 类里拿已经加载并切分好的策略变量
        emails = getattr(Config, "TO_EMAIL_STRATEGY", [])

        # 如果 config 里已经是切分好的列表，直接清洗空格后返回
        if isinstance(emails, list):
            return [str(e).strip() for e in emails if str(e).strip()]

        # 兼容以防万一在某些特殊环境下变成字符串的情况
        if isinstance(emails, str):
            return [e.strip() for e in emails.replace("，", ",").split(",") if e.strip()]

    except Exception as e:
        logging.error(f"❌ 动态解析策略信号邮件收件人失败: {e}")
    return []


# ======================== 任务 1：1分钟高频 K线爬取 ========================
async def job():
    logging.info("开始执行任务 → 爬取并同步K线数据（每分钟高频对齐）...")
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
        # ⚡ 效率修复：从循环单条提交进化为高性能 mappings 批量提交，消除潜在死锁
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
                constraint="uix_kline_unique",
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
        logging.info(f"✅ K线历史主数据高频洗净入库完成：批量提交 {len(kline_list)} 条记录")
    except Exception as e:
        logging.error(f"❌ K线同步入库发生严重故障: {str(e)}", exc_info=True)


# ======================== 任务 2：20秒高频价格监控及策略扫描 ========================
async def realtime_price_job():
    logging.info("🚀 20秒高频实时价格监控及策略秒级扫描协程已独立启动")
    if not crawler_instance.exchanges:
        await crawler_instance.init_exchanges()

    while True:
        logging.info("===== 新一轮20秒策略扫描循环开始 =====")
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

            if results:
                async with AsyncSessionLocal() as sess:
                    price_mappings = [{
                        "exchange": res["exchange"],
                        "symbol": res["symbol"],
                        "price": res["price"],
                        "timestamp": res["timestamp"]
                    } for res in results]

                    stmt = insert(RealtimePrice)
                    upsert_price = stmt.on_conflict_do_update(
                        index_elements=["exchange", "symbol"],
                        set_={
                            "price": stmt.excluded.price,
                            "timestamp": stmt.excluded.timestamp
                        }
                    )
                    await sess.execute(upsert_price, price_mappings)
                    await sess.commit()

            for ex in Config.EXCHANGES:
                for symbol in Config.SYMBOLS.get(ex, []):
                    try:
                        hits = await run_all_strategies(ex, symbol)
                        if hits:
                            logging.info(f"🔥【策略触发捕捉成功】{ex} | {symbol} | {hits}")
                    except Exception as e:
                        logging.error(f"❌ 高频实时策略逻辑执行异常 {ex} {symbol}：{str(e)}")

        except Exception as e:
            logging.error(f"❌ 高频实时循环扫描出现故障: {e}", exc_info=True)

        elapsed = asyncio.get_event_loop().time() - start_time
        await asyncio.sleep(max(0.1, 20.0 - elapsed))


# ======================== 任务 3：整点报告 ========================
async def hourly_report_job():
    logging.info("⏰ 触发整点大盘多周期数据报表构建工作...")
    try:
        # 直接调用生成 HTML 内容，不再在外面做不匹配的 None 校验拦截
        hourly_content = await build_hourly_email_content()
        to_emails = get_hourly_to_emails()

        logging.info(f"📬 正在下发整点大盘报表至: {to_emails}")
        send_email_report("🔔 虚拟货币小时级涨跌报告", hourly_content, to_emails=to_emails)
        logging.info("✅ 小时级报告邮件分发成功")
    except Exception as e:
        logging.error(f"❌ 小时级大盘邮件构建或发送失败：{str(e)}", exc_info=True)


# ======================== 任务 4：数据维护清理逻辑 ========================
async def auto_clean_old_data_job():
    logging.info("🧹 开始清理数据库历史沉淀 → 剔除 2 天前的旧流水记录")
    try:
        from sqlalchemy import delete
        two_days_ago = datetime.now(timezone.utc) - timedelta(days=2)  # 修复过时警告

        async with AsyncSessionLocal() as sess:
            stmt_price = delete(RealtimePrice).where(RealtimePrice.timestamp < two_days_ago)
            await sess.execute(stmt_price)

            stmt_signal = delete(StrategySignal).where(StrategySignal.triggered_at < two_days_ago)
            await sess.execute(stmt_signal)

            await sess.commit()
            logging.info(f"✅ 自动维护清理完成！旧的记录已成功删除。")
    except Exception as e:
        logging.error(f"❌ 数据库自动清理维护作业失败：{str(e)}", exc_info=True)


# ======================== 定时任务调度配置 ========================
def start_scheduler():
    scheduler = AsyncIOScheduler()

    # 1. 将 minute 设定为 "*"，每分钟高频抓取 K 线
    scheduler.add_job(
        job,
        "cron",
        minute="*",
        misfire_grace_time=30,
        max_instances=1
    )

    # 2. 整点大盘邮件错峰在每小时的第 3 分钟触发
    scheduler.add_job(
        hourly_report_job,
        "cron",
        minute="3",  # 👈 锁定在每小时的第 3 分钟发信
        misfire_grace_time=300,
        max_instances=1
    )

    # 3. 每日清理维护任务
    scheduler.add_job(
        auto_clean_old_data_job,
        "cron",
        hour="3",
        minute="0",
        misfire_grace_time=600,
        max_instances=1
    )

    scheduler.start()
    logging.info(f"✅ APScheduler 定时引擎重构完成：爬虫切换至 [1分钟高频同步]，报表邮件错峰锁定 [整点+3分钟]。")


def validate_config():
    for ex in Config.EXCHANGES:
        if ex not in Config.SYMBOLS:
            raise Exception(f"配置验证错误: 启用了交易所 '{ex}' 但未在其对应的 SYMBOLS 中设定需要监控的品种")


# ======================== 主入口程序 ========================
async def main():
    validate_config()
    await create_tables()

    # 启动异步定时任务调度器
    start_scheduler()

    # 将 20 秒高频抓取与扫描任务独立挂载至后台任务协程中运行
    asyncio.create_task(realtime_price_job())

    logging.info("🚀 虚拟货币大盘监控及精细化整点复盘系统已安全挂起运行。")

    # 优雅挂起
    stop_event = asyncio.Event()
    await stop_event.wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("程序已被用户手动终止退出。")
    except Exception as e:
        logging.critical(f"主运行程序发生致命崩溃：{e}", exc_info=True)