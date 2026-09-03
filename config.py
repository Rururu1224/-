import os
from dotenv import load_dotenv
load_dotenv()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

def load_symbols_from_file(file_name:str) -> list:

    file_path = os.path.join(BASE_DIR, file_name)
    symbols = []

    if os.path.exists(file_path):
        with open(file_path, "r", encoding="utf-8") as f:
            for line in f:
                symbol = line.strip()
                # 过滤掉空行和以 # 开头的注释行
                if symbol and not symbol.startswith("#"):
                    if symbol not in symbols:
                        symbols.append(symbol)
    else:
        print(f"⚠️ 警告: 未找到 {file_path} 文件！")

    return symbols


# 移除原有的 load_symbols 函数，替换为直接定义币种列表
class Config:
    PG_HOST = os.getenv("PG_HOST")
    PG_PORT = int(os.getenv("PG_PORT"))
    PG_USER = os.getenv("PG_USER")
    PG_PASSWORD = os.getenv("PG_PASSWORD")
    PG_DATABASE = os.getenv("PG_DATABASE")

    PROXY = "http://127.0.0.1:7890"
    AIOHTTP_PROXY = "http://127.0.0.1:7890"

    EXCHANGES = ["binance",]

    # 直接定义需要监控的币种列表
    BINANCE_ALL = load_symbols_from_file("binance.txt")

    TOPTWO_SYMBOLS = set(load_symbols_from_file("toptwo.txt"))

    SYMBOLS = {
        "binance": BINANCE_ALL,
        #"gateio": GATEIO_ALL
    }

    TIMEFRAMES = ["1h",'1d']
    LIMIT = 100

    SMTP_EMAIL = os.getenv("SMTP_EMAIL")
    SMTP_PASSWORD = os.getenv("SMTP_PASSWORD")
    SMTP_SERVER = os.getenv("SMTP_SERVER")

    # 策略触发邮件收件人
    TO_EMAIL_STRATEGY = (
        os.getenv("TO_EMAIL_STRATEGY", "").split(",")
        if os.getenv("TO_EMAIL_STRATEGY")
        else []
    )
    # 小时级报告收件人
    TO_EMAIL_HOURLY = (
        os.getenv("TO_EMAIL_HOURLY", "").split(",")
        if os.getenv("TO_EMAIL_HOURLY")
        else []
    )
    # 涨跌TOP报告收件人
    TO_EMAIL_TOP = (
        os.getenv("TO_EMAIL_TOP", "").split(",")
        if os.getenv("TO_EMAIL_TOP")
        else []
    )

    TO_EMAIL = os.getenv("TO_EMAIL")