# strategies/drop_6.py
import logging
from typing import List
from datetime import datetime, timezone, timedelta
from strategies.base import BaseStrategy, calc_real_drop
from strategies.signal_helper import save_signal, send_signal_email

logger = logging.getLogger(__name__)
from core.store import store

class StrategyDrop6(BaseStrategy):
    name: str = "drop_6"

    async def analyze(self, exchange: str, symbol: str) -> bool:
        """
        策略六规则：
        1. 当前日线B为下跌（跌幅<0）
        2. B前2天内存在日线跌幅 ≤ -12%，取最近一根为A点
        3. B往前20天内至少4根日线跌幅 ≤ -5%
        4. B实时价格是近20天最低价
        5. 当前B价 ≤ A点最低价 * 0.92
        6. 当前价格 ≤ 本策略上次触发价的98%
        """



        try:
            # 拉取20根日线足够覆盖周期
            day_klines: List = await self.get_klines(exchange, symbol, timeframe="1d", limit=20)
            if len(day_klines) < 20:
                logger.warning(f"[{self.name}] {symbol} 日线不足20根，跳过")
                return False

            beijing_tz = timezone(timedelta(hours=8))
            # B点 = 最新一根日线
            b_k = day_klines[0]
            b_open = float(b_k.open)
            b_close = float(b_k.close)
            b_low = float(b_k.low)
            b_drop = round(calc_real_drop(b_open, b_close), 2)
            # 条件1：当前B下跌
            if b_drop >= 0:
                return False
            b_utc = b_k.timestamp
            b_time_str = b_utc.astimezone(beijing_tz).strftime("%m-%d")

            # 获取实时B价格
            current_price_b = await self.get_realtime_price(exchange, symbol)
            if current_price_b is None:
                logger.warning(f"[{self.name}] {symbol} 获取实时价失败")
                return False

            # 查找A：B前2天内（索引1、2）跌幅 <=-12%，取最近
            a_k = None
            a_time_str = "无"
            a_low = 0.0
            a_drop = 0.0
            # 前两根（昨天、前天）
            for k in day_klines[1:3]:
                ko = float(k.open)
                kc = float(k.close)
                kd = calc_real_drop(ko, kc)
                if kd <= -12:
                    a_k = k
                    break
            if a_k is None:
                logger.info(f"[{self.name}] {symbol} 前2天无≤-12%阴线，跳过")
                return False
            # 赋值A信息
            a_open = float(a_k.open)
            a_close = float(a_k.close)
            a_low = float(a_k.low)
            a_drop = round(calc_real_drop(a_open, a_close), 2)
            a_utc = a_k.timestamp
            a_time_str = a_utc.astimezone(beijing_tz).strftime("%m-%d")
            a_low_92 = round(a_low * 0.92, 4)

            # 条件2：当前价 <= A最低价92%
            if current_price_b > a_low_92:
                return False

            # 统计近20天所有≤-5%日线数量
            count_drop5 = 0
            drop5_list = []
            min_20d = min(float(k.low) for k in day_klines[:20])
            for k in day_klines[:20]:
                ko = float(k.open)
                kc = float(k.close)
                kd = round(calc_real_drop(ko, kc), 2)
                if kd <= -5:
                    count_drop5 += 1
                    kt = k.timestamp.astimezone(beijing_tz).strftime("%m-%d")
                    drop5_list.append(f"{kt}({kd}%)")
            # 条件3：至少4根 ≤-5%
            if count_drop5 < 4:
                logger.info(f"[{self.name}] {symbol} 20天内仅{count_drop5}根≤-5%，不足4根")
                return False
            # 条件4：当前价是20天最低
            if current_price_b > min_20d:
                return False

            # 条件5：当前价 <= 上次触发价98%
            last_trig_price = await self.get_last_trigger_price(exchange, symbol)
            last_98_val = 0.0
            if last_trig_price is not None:
                last_98_val = round(last_trig_price * 0.98, 4)
                if current_price_b > last_98_val:
                    logger.info(f"[{self.name}] {symbol} 当前价高于上次触发98阈值，跳过")
                    return False

            # 组装邮件详情
            detail_info = {
                "b_time_str": b_time_str,
                "b_open": round(b_open, 4),
                "b_close": round(b_close, 4),
                "b_drop": b_drop,
                "current_price_b": round(current_price_b, 4),
                # A点信息
                "a_time_str": a_time_str,
                "a_low": round(a_low, 4),
                "a_drop": a_drop,
                "a_low_92": a_low_92,
                # 20天统计
                "min_20d": round(min_20d, 4),
                "count_drop5": count_drop5,
                "drop5_list": "、".join(drop5_list),
                # 防重复触发
                "last_trigger_price": round(last_trig_price, 4) if last_trig_price else 0,
                "last_98_val": last_98_val
            }

            logger.info(f"🔥[{self.name}] {exchange} {symbol} 触发，现价{current_price_b}")



            try:
                await save_signal(exchange, symbol, self.name, current_price_b)
                await send_signal_email(exchange, symbol, self.name, current_price_b, detail_info)
            except Exception as e:
                logger.error(f"[{self.name}] 邮件/入库异常 {symbol}: {str(e)}", exc_info=True)
            return True

        except Exception as err:
            logger.error(f"[{self.name}] 策略全局异常 {symbol}: {str(err)}", exc_info=True)
        return False