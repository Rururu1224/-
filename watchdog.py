# watchdog.py
import os
import time
import psutil
import socket
import logging
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv
import requests

# 1. 独立加载配置
load_dotenv()

# 日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [WATCHDOG] - %(levelname)s - %(message)s"
)

# ----------------- 配置提取 -----------------
SMTP_EMAIL = os.getenv("SMTP_EMAIL")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD")
SMTP_SERVER = os.getenv("SMTP_SERVER", "smtp.qq.com")

TO_EMAIL_HOURLY = (
    os.getenv("TO_EMAIL_HOURLY", "").split(",")
    if os.getenv("TO_EMAIL_HOURLY")
    else []
)
TO_EMAILS = [e.strip() for e in TO_EMAIL_HOURLY if e.strip()]

PROXY_HOST = os.getenv("PROXY_HOST", "127.0.0.1")
PROXY_PORT = int(os.getenv("PROXY_PORT", "7890"))

LOG_FILE_PATH = "crypto_monitor.log"
CHECK_INTERVAL_SECONDS = 60  # 监控检查频率（秒）
MAX_LOG_INACTIVE_SECONDS = 180  # 日志/主程序无动作的最长时间上限（3分钟假死判断）
ALERT_COOLDOWN_SECONDS = 1800  # 告警邮件冷却时间（30分钟内不重复发同一故障）

last_alert_time = 0


# ----------------- 邮件发送工具 -----------------
def send_alert_email(subject: str, body_html: str):
    """独立邮件发送，不依赖外部自定义库，防止因为主程序崩溃影响邮件发不出去"""
    global last_alert_time
    now = time.time()

    # 冷却时间控制
    if now - last_alert_time < ALERT_COOLDOWN_SECONDS:
        logging.warning("⚠️ 处于告警冷却期内，跳过重复邮件发送。")
        return

    if not TO_EMAILS:
        logging.error("❌ 未找到 TO_EMAIL_HOURLY 收件人配置，无法发送邮件")
        return

    try:
        import yagmail
        yag = yagmail.SMTP(
            user=SMTP_EMAIL,
            password=SMTP_PASSWORD,
            host=SMTP_SERVER
        )
        yag.send(to=TO_EMAILS, subject=subject, contents=body_html)
        last_alert_time = now
        logging.info(f"🚨 [看门狗告警发送成功] 收件人: {TO_EMAILS}")
    except Exception as e:
        logging.error(f"❌ 看门狗发送邮件失败: {e}")


# ----------------- 核心探针检查项 -----------------
def check_process_running(process_keyword="main.py") -> bool:
    """检查 main.py 主进程是否存在"""
    for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
        try:
            cmdline = proc.info.get('cmdline')
            if cmdline and any(process_keyword in arg for arg in cmdline):
                # 排除当前 watchdog 自身
                if "watchdog.py" not in "".join(cmdline):
                    return True
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            pass
    return False


def check_local_proxy_port() -> bool:
    """检查本地代理端口 (例如 127.0.0.1:7890) 是否通畅"""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(3)
    try:
        s.connect((PROXY_HOST, PROXY_PORT))
        s.close()
        return True
    except Exception:
        return False


def check_external_network() -> bool:
    """检查经由代理访问币安 API 是否通畅"""
    proxies = {
        "http": f"http://{PROXY_HOST}:{PROXY_PORT}",
        "https": f"http://{PROXY_HOST}:{PROXY_PORT}"
    }
    try:
        # 请求币安 ping 接口测试连通性
        res = requests.get("https://api.binance.com/api/v3/ping", proxies=proxies, timeout=5)
        return res.status_code == 200
    except Exception:
        return False


def check_log_staleness() -> tuple[bool, int]:
    """检查日志文件最后修改时间，判断主程序是否死锁假死"""
    if not os.path.exists(LOG_FILE_PATH):
        return False, 9999

    mtime = os.path.getmtime(LOG_FILE_PATH)
    inactive_seconds = int(time.time() - mtime)

    if inactive_seconds > MAX_LOG_INACTIVE_SECONDS:
        return False, inactive_seconds
    return True, inactive_seconds


# ----------------- 监控巡检主循环 -----------------
def run_watchdog():
    logging.info("🛡️ 量化主程序看门狗 (Watchdog) 启动，开始巡检...")

    while True:
        try:
            now_str = datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S')

            # 1. 检查主进程是否存在
            is_alive = check_process_running("main.py")
            if not is_alive:
                logging.error("❌ 致命异常: main.py 主程序进程已被杀死或异常退出！")
                send_alert_email(
                    "🚨【系统崩溃告警】量化主程序进程中断！",
                    f"<h3>量化交易主程序已停止运行</h3>"
                    f"<p><b>触发时间：</b>{now_str} (北京时间)</p>"
                    f"<p><b>故障原因：</b>检测到 <code>main.py</code> 进程不存在，程序已意外崩溃退出。</p>"
                    f"<p>请立即登录服务器排查日志并重新启动系统！</p>"
                )
                time.sleep(CHECK_INTERVAL_SECONDS)
                continue

            # 2. 检查本地代理端口
            proxy_ok = check_local_proxy_port()
            if not proxy_ok:
                logging.error(f"❌ 代理异常: 本地代理 {PROXY_HOST}:{PROXY_PORT} 连接失败！")
                send_alert_email(
                    "🚨【网络/代理故障告警】7890 代理软件连接断开！",
                    f"<h3>本地代理软件未响应</h3>"
                    f"<p><b>触发时间：</b>{now_str} (北京时间)</p>"
                    f"<p><b>故障原因：</b>看门狗无法连接到本地代理端口 <code>{PROXY_HOST}:{PROXY_PORT}</code>，Clash/V2Ray 代理进程可能崩溃。</p>"
                )
                time.sleep(CHECK_INTERVAL_SECONDS)
                continue

            # 3. 检查外网/交易所连通性
            ext_ok = check_external_network()
            if not ext_ok:
                logging.error("❌ 网络断开: 无法通过代理连接至币安 API！")
                send_alert_email(
                    "🚨【数据源告警】获取交易所数据失败/网络阻塞！",
                    f"<h3>交易所 API 访问失败</h3>"
                    f"<p><b>触发时间：</b>{now_str} (北京时间)</p>"
                    f"<p><b>故障原因：</b>通过代理 <code>{PROXY_HOST}:{PROXY_PORT}</code> 请求 <code>api.binance.com</code> 异常，可能节点失效、网络被封锁或交易所接口拥堵。</p>"
                )
                time.sleep(CHECK_INTERVAL_SECONDS)
                continue

            # 4. 检查主程序假死/死锁 (Log 无更新)
            log_active, inactive_sec = check_log_staleness()
            if not log_active:
                logging.error(f"❌ 进程假死: main.py 已经 {inactive_sec} 秒没有新的日志输出！")
                send_alert_email(
                    "🚨【进程假死告警】量化主程序卡死/停止更新！",
                    f"<h3>量化主程序陷入无响应/假死状态</h3>"
                    f"<p><b>触发时间：</b>{now_str} (北京时间)</p>"
                    f"<p><b>故障原因：</b><code>main.py</code> 进程存在，但日志 <code>{LOG_FILE_PATH}</code> 已有 <b>{inactive_sec}</b> 秒未输出任何新数据，可能陷入异步协程死锁或超时卡死。</p>"
                )
                time.sleep(CHECK_INTERVAL_SECONDS)
                continue

            logging.info(f"✅ 系统健康 - main.py 正常运行 | 代理通畅 | 日志更新活跃 ({inactive_sec}s 前)")

        except Exception as e:
            logging.error(f"看门狗运行发生内部异常: {e}")

        time.sleep(CHECK_INTERVAL_SECONDS)


if __name__ == "__main__":
    run_watchdog()