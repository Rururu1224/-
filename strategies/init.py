# strategies/__init__.py
from strategies.base import BaseStrategy
# from .drop_30d2 import StrategyDrop30d
# from .extreme_drop_20d3 import StrategyExtremeDrop20d
# from .hh457 import StrategyHH457
# from .vd_abpre import StrategyVDABPre
# from .vd_abc98 import StrategyVDABC98
# from .abcd28 import StrategyABCD28
# from .vd_abc4h import StrategyVDABC4H
from .vd_hourly1 import StrategyVdHourly
# from .drop_4 import StrategyDrop4
# from .drop_5 import StrategyDrop5
# from .drop_6 import StrategyDrop6
from .drop_7 import Strategy7

# 所有策略列表
ALL_STRATEGIES = [
    # StrategyHH457(),
    # StrategyVDABPre(),
    # StrategyVDABC98(),
    # StrategyABCD28(),
    # StrategyVDABC4H(),
    StrategyVdHourly(),
    # StrategyDrop30d(),
    # StrategyExtremeDrop20d(),
    # StrategyDrop4(),
    # StrategyDrop5(),
    # StrategyDrop6(),
    Strategy7(),
]

async def run_all_strategies(exchange: str, symbol: str):
    """运行所有策略，返回触发的策略名列表"""
    hits = []
    for strategy in ALL_STRATEGIES:
        if await strategy.run(exchange, symbol):
            hits.append(strategy.name)
    return hits