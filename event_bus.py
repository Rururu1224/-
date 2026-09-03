# event_bus.py
import asyncio
import logging
from typing import Callable, Dict, List, Any

logger = logging.getLogger(__name__)

class EventBus:
    """进程内异步事件总线 (Pub/Sub)"""
    def __init__(self):
        self._listeners: Dict[str, List[Callable]] = {}

    def subscribe(self, event_type: str, listener: Callable):
        """订阅事件"""
        if event_type not in self._listeners:
            self._listeners[event_type] = []
        if listener not in self._listeners[event_type]:
            self._listeners[event_type].append(listener)
            logger.info(f"✅ 成功订阅事件 [{event_type}] -> {listener.__name__}")

    async def publish(self, event_type: str, data: Any = None):
        """发布事件并异步并行通知所有订阅者"""
        listeners = self._listeners.get(event_type, [])
        if not listeners:
            return

        tasks = []
        for listener in listeners:
            if asyncio.iscoroutinefunction(listener):
                tasks.append(asyncio.create_task(listener(data)))
            else:
                # 同步函数封装为异步运行，防止阻塞
                loop = asyncio.get_running_loop()
                tasks.append(loop.run_in_executor(None, listener, data))

        if tasks:
            # 允许并发执行所有监听器的任务
            await asyncio.gather(*tasks, return_exceptions=True)

# 全局单例
event_bus = EventBus()