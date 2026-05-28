from dotenv import load_dotenv
import os

load_dotenv()


class Config:
    PG_HOST = os.getenv("PG_HOST")
    PG_PORT = int(os.getenv("PG_PORT"))
    PG_USER = os.getenv("PG_USER")
    PG_PASSWORD = os.getenv("PG_PASSWORD")
    PG_DATABASE = os.getenv("PG_DATABASE")

    PROXY = {
        "http": f"http://{os.getenv('PROXY_HOST')}:{os.getenv('PROXY_PORT')}",
        "https": f"http://{os.getenv('PROXY_HOST')}:{os.getenv('PROXY_PORT')}"
    }


    EXCHANGES = ["binance", "gateio"]

    # 只保留 BTC/USDT、ETH/USDT
    SYMBOLS = {
        'binance': [
            'BTC/USDT', 'ETH/USDT'
        ],
        'gateio': [
            'BTC/USDT', 'ETH/USDT'
        ]
    }

    TIMEFRAMES = ['5m', '15m', '30m', '1h','1d']
    LIMIT = 100

    # 邮件配置
    SMTP_EMAIL = os.getenv("SMTP_EMAIL")
    SMTP_PASSWORD = os.getenv("SMTP_PASSWORD")
    SMTP_SERVER = os.getenv("SMTP_SERVER")
    TO_EMAIL = os.getenv("TO_EMAIL")