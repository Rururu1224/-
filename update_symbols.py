import asyncio
import ccxt.async_support as ccxt
import time

# ---------------- 配置区（你改成自己的）----------------
TIMEOUT = 30000  # 30秒超时
RETRY_TIMES = 3   # 失败重试3次
USE_PROXY = False # 要不要代理？国内通常要
PROXY_URL = "http://127.0.0.1:7890"  # 你的代理地址

async def fetch_valid_symbols(exchange_id, filename):
    print(f"[{exchange_id}] 开始拉取交易对...")

    # 1. 创建交易所实例（加大超时+限速）
    ex = getattr(ccxt, exchange_id)({
        "enableRateLimit": True,
        "timeout": TIMEOUT,
        "options": {"defaultType": "spot"}
    })

    # 2. 加代理（国内必用）
    if USE_PROXY:
        ex.proxy = PROXY_URL
        print(f"[{exchange_id}] 使用代理: {PROXY_URL}")

    valid_symbols = []
    for attempt in range(RETRY_TIMES):
        try:
            await ex.load_markets()
            break
        except Exception as e:
            print(f"[{exchange_id}] 第{attempt+1}次失败: {e}")
            if attempt == RETRY_TIMES - 1:
                await ex.close()
                print(f"[{exchange_id}] 彻底失败！")
                return
            await asyncio.sleep(3)

    # 3. 过滤：只留 USDT 现货、active、trading
    for symbol, market in ex.markets.items():
        if ("/USDT" in symbol and
            market.get("spot") and
            market.get("active") and
            market.get("status") == "trading"):
            valid_symbols.append(symbol)

    valid_symbols = sorted(list(set(valid_symbols)))
    with open(filename, "w", encoding="utf-8") as f:
        for sym in valid_symbols:
            f.write(sym + "\n")

    print(f"✅ {filename} 完成，共 {len(valid_symbols)} 个")

    # 4. 必须关闭！
    await ex.close()

async def main():
    await fetch_valid_symbols("binance", "binance1.txt")
    await fetch_valid_symbols("gateio", "gateio.txt") # 你要gateio再开

if __name__ == "__main__":
    asyncio.run(main())