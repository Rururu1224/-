import asyncio
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timedelta  # 💡 新增：用于计算时间差
from sqlalchemy import delete  # 💡 新增：用于构建删除语句

# 从你的 database 模块中引入 StrategySignal（信号表模型）
from database import AsyncSessionLocal, create_tables, KlineData, RealtimePrice, StrategySignal
from crawler import CryptoCrawler
from config import Config
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy.dialects.postgresql import insert
from email_sender import send_email_report
from data_stat import get_rise_top3, get_fall_top3, build_mail_content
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
    handlers=[
        file_handler,
        logging.StreamHandler()
    ]
)

crawler = CryptoCrawler()


# ======================== 📢 核心追加：获取20秒最新实时价格并写入数据库 ========================
async def realtime_price_job():
    async with AsyncSessionLocal() as sess:
        for ex_id in Config.EXCHANGES:
            symbols = Config.SYMBOLS.get(ex_id, [])
            for symbol in symbols:
                try:
                    res = await crawler.fetch_realtime_price(ex_id, symbol)
                    if res:
                        stmt = insert(RealtimePrice).values(
                            exchange=res["exchange"],
                            symbol=res["symbol"],
                            price=res["price"],
                            timestamp=res["timestamp"]
                        ).on_conflict_do_update(
                            index_elements=["exchange", "symbol"],
                            set_={"price": res["price"], "timestamp": res["timestamp"]}
                        )
                        await sess.execute(stmt)
                except Exception as e:
                    pass
        await sess.commit()


async def start_realtime_loop():
    await crawler.init_exchanges()
    logging.info("🚀 20秒高频实时价格监控引擎已启动...")
    while True:
        try:
            await realtime_price_job()
        except Exception as e:
            logging.error(f"❌ 实时价格轮询异常: {e}")
        await asyncio.sleep(20)


# ======================== 核心定时任务 ========================
async def job():
    logging.info("--------------------------------------------------")
    logging.info("🔄 开始执行定时任务：抓取K线数据并检测信号...")

    if not crawler.exchanges:
        await crawler.init_exchanges()

    all_signals = []

    # 1. 抓取并保存数据
    async with AsyncSessionLocal() as sess:
        for ex_id in Config.EXCHANGES:
            symbols = Config.SYMBOLS.get(ex_id, [])
            for tf in Config.TIMEFRAMES:
                for symbol in symbols:
                    klines = await crawler.fetch_kline(ex_id, symbol, tf, Config.LIMIT)
                    if not klines:
                        continue

                    for kl in klines:
                        stmt = insert(KlineData).values(
                            exchange=kl["exchange"],
                            symbol=kl["symbol"],
                            timestamp=kl["timestamp"],
                            open=kl["open"],
                            high=kl["high"],
                            low=kl["low"],
                            close=kl["close"],
                            change_percent=kl["change_percent"],
                            timeframe=kl["timeframe"]
                        ).on_conflict_do_update(
                            constraint="uix_kline_unique",
                            set_={
                                "open": kl["open"],
                                "high": kl["high"],
                                "low": kl["low"],
                                "close": kl["close"],
                                "change_percent": kl["change_percent"]
                            }
                        )
                        await sess.execute(stmt)
        await sess.commit()
    logging.info("✅ 历史K线数据同步成功")

    # 2. 运行所有策略检测
    for ex_id in Config.EXCHANGES:
        symbols = Config.SYMBOLS.get(ex_id, [])
        for symbol in symbols:
            try:
                signals = await run_all_strategies(ex_id, symbol)
                if signals:
                    all_signals.extend(signals)
            except Exception as e:
                logging.error(f"❌ 运行 {ex_id} - {symbol} 的策略时出错: {str(e)}", exc_info=True)

    # 3. 存储并发送报警邮件
    if all_signals:
        logging.info(f"🎯 本轮共触发 {len(all_signals)} 个策略信号！开始处理...")
        async with AsyncSessionLocal() as sess:
            for sig in all_signals:
                sess.add(StrategySignal(
                    exchange=sig["exchange"],
                    symbol=sig["symbol"],
                    strategy_name=sig["strategy_name"],
                    price=sig["price"],
                    triggered_at=sig["triggered_at"]
                ))
            await sess.commit()

        mail_body = "💡 【策略报警触发通知】\n\n"
        for s in all_signals:
            mail_body += f"🚨 交易所: {s['exchange']} | 币种: {s['symbol']} | 策略: {s['strategy_name']} | 触发价格: {s['price']} | 时间: {s['triggered_at'].strftime('%Y-%m-%d %H:%M:%S')}\n"

        to_emails = [e.strip() for e in Config.TO_EMAIL_STRATEGY.split(",") if e.strip()]
        send_email_report("🚨 量化策略实时买卖信号预警", mail_body, to_emails=to_emails)
    else:
        logging.info("🔍 本轮扫描结束，未发现满足条件的策略信号。")


# ======================== 核心任务 3：整点大盘涨跌幅汇总报告 ========================
async def hourly_report_job():
    """每个整点准时触发，但在内部先延迟30秒，确保爬虫已经将数据存入数据库"""
    logging.info("⏰ 收到整点大盘报表触发信号，开始等待 30 秒以错开爬虫并发...")

    # 🌟【核心修复】整点触发后延迟 30 秒再查询，保证 00 分的爬虫任务已经完成最新整点数据写入
    await asyncio.sleep(30)

    logging.info("⏰ 延迟等待结束，开始构建整点大盘多周期数据报表...")
    try:
        html_content = await build_hourly_email_content()
        to_emails = [e.strip() for e in Config.TO_EMAIL_HOURLY.split(",") if e.strip()]
        send_email_report("📊 小时级涨跌幅报告", html_content, to_emails=to_emails)
        logging.info("✅ 整点大盘报表邮件发送成功")
    except Exception as e:
        logging.error(f"❌ 构建或发送整点数据报告遭遇错误: {str(e)}", exc_info=True)


# ======================== 核心任务 4：自动清理历史过期数据 ========================
async def auto_clean_old_data_job():
    """每天凌晨 3:00 自动清理 7 天前累积的过期 K 线数据，保持数据库轻量高效"""
    logging.info("🧹 正在启动每日例行数据清理任务...")
    try:
        seven_days_ago = datetime.utcnow() - timedelta(days=7)
        async with AsyncSessionLocal() as sess:
            stmt = delete(KlineData).where(KlineData.timestamp < seven_days_ago)
            result = await sess.execute(stmt)
            await sess.commit()
            logging.info(f"✅ 历史数据清理完毕，成功移除 {result.rowcount} 条 7 天前的旧 K 线记录")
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

    # 保持配置为整点 minute="0" 触发，具体的延迟交由 job 内部的 sleep 异步挂起处理
    scheduler.add_job(
        hourly_report_job,
        "cron",
        minute="0",
        misfire_grace_time=300,
        max_instances=1
    )

    # 每天凌晨 3:00 自动跑一次清理任务
    scheduler.add_job(
        auto_clean_old_data_job,
        "cron",
        hour="3",
        minute="0",
        misfire_grace_time=600,
        max_instances=1
    )

    scheduler.start()
    logging.info(
        f"✅ 定时任务已启动：每 {interval_minutes} 分钟执行常规任务，每整点（内部延迟30s）执行小时报告，每日03:00执行数据清理")


def validate_config():
    for ex in Config.EXCHANGES:
        if ex not in Config.SYMBOLS:
            raise Exception(f"配置错误: 启用了交易所 '{ex}' 但未在 Config.SYMBOLS 中定义其币种列表")


# ======================== 异步入口 ========================
async def main():
    logging.info("==================================================")
    logging.info("🎯 正在启动虚拟货币量化行情监控系统...")

    validate_config()
    await create_tables()
    start_scheduler(interval_minutes=5)
    await start_realtime_loop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("⏹️ 系统已正常退出。")