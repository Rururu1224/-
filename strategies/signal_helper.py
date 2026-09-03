# strategies/signal_helper.py
from database import AsyncSessionLocal, StrategySignal
from email_sender import send_email_report
from datetime import datetime, timezone
import asyncio
from config import Config


async def save_signal(exchange: str, symbol: str, strategy_name: str, price: float):
    """保存信号入库"""
    try:
        async with AsyncSessionLocal() as session:
            signal = StrategySignal(
                exchange=exchange,
                symbol=symbol,
                strategy_name=strategy_name,
                price=price,
                triggered_at=datetime.now(timezone.utc)
            )
            session.add(signal)
            await session.commit()
    except Exception:
        pass


def get_strategy_details(strategy_name: str, price: float, strategy_details: dict = None):
    """根据策略名称生成策略描述与满足条件指标"""
    details = strategy_details or {}

    # 策略一 vd_hourly
    if strategy_name == "vd_hourly":
        return {
            "desc": "<b>[策略一] 小时级超跌突变信号</b><br>监控1小时周期，寻找在24小时内突发剧烈下挫，且前置6小时内有大幅阴线洗盘的标的。",
            "conditions": f"""
① A时刻：{details.get('a_time_str', '无')}<br>
② E时刻：{details.get('e_time_str', '无')}<br>
③ 1H周期A线虚降：{details.get('drop_a', 0)}% (≥1.4%)<br>
④ A点最低价：{details.get('a_low', 0)}，A最低价97%：{details.get('a_low_97', 0)}<br>
⑤ 当前B价：{details.get('current_price_b', 0)} (≤A最低价97%: {details.get('a_low_97', 0)})<br>
⑥ 近4h最低价：{details.get('lowest_4h', 0)} (B价≤该值)<br>
⑦ E点跌幅：{details.get('e_drop', 0)}% (≥2%)，E收盘价：{details.get('e_close', 0)} (≤A收盘价：{details.get('a_close', 0)})<br>
⑧ A-B时间差：{details.get('a_b_hours_diff', 0)}小时 (≤24小时)<br>
⑨ 上一次触发价格：{details.get('last_trigger_price', 0)}，其98%：{details.get('last_trigger_98', 0)} (当前价≤该值)<br>
⑩ A前2天存在单日涨幅>10%：{details.get('two_days_over_10')}，对应日线日期：{details.get('two_over_10_time', '无')}，涨跌幅：{details.get('two_over_10_rate', 0)}%<br>
⑪ A前4天存在单日涨幅>20%：{details.get('four_days_over_20')}，对应日线日期：{details.get('over_20_day_time', '无')}，涨跌幅：{details.get('over_20_day_rate', 0)}%
            """
        }
    # 策略二 drop_30d
    elif strategy_name == "drop_30d":
        return {
            "desc": "<b>[策略二] 30日极端跌幅探底</b><br>监控日线周期，捕捉在30天历史低位附近，单日或双日连续发生极端暴跌的标的。",
            "conditions": f"""
① 最近30天最小值价格：{details.get('min_30d_price', 0)}<br>
② 最近30天最小值出现时间：{details.get('min_30d_time', '无')}<br>
③ 当日跌幅：{details.get('today_drop', 0)}% (单日≥30% 或 两日合计≥30%)<br>
④ 前一日跌幅：{details.get('yesterday_drop', 0)}%<br>
⑤ 上一次触发价格：{details.get('last_trigger_price', 0)}，其98%阈值：{details.get('last_98', 0)} (当前价≤该值)
            """
        }
    # 策略三 extreme_drop_20d
    elif strategy_name == "extreme_drop_20d":
        return {
            "desc": "<b>[策略三] 20日极限连跌破位</b><br>监控日线周期，处于20日价格冰点，且5天内出现连续两日大幅下跌。",
            "conditions": f"""
① 最近20天最小值价格：{details.get('min_20d_price', 0)}<br>
② 最近20天最小值出现时间：{details.get('min_20d_time', '无')}<br>
③ 当日跌幅：{details.get('today_drop', 0)}% (≥10%)<br>
④ 近5天连续下跌A线时间：{details.get('a_time', '无')}，A跌幅：{details.get('a_drop', 0)}%<br>
⑤ 近5天连续下跌B线时间：{details.get('b_time', '无')}，B跌幅：{details.get('b_drop', 0)}%<br>
⑥ AB合计跌幅：{details.get('a_drop', 0) + details.get('b_drop', 0)}% (≥27%)<br>
⑦ 上一次触发价格：{details.get('last_trigger_price', 0)}，其98%阈值：{details.get('last_98', 0)} (当前价≤该值)
            """
        }
    # 策略四 drop_4
    elif strategy_name == "drop_4":
        day_text = ""
        day_list = details.get("prev_3_day", [])
        for d in day_list:
            day_text += f"日期:{d['date']} | 开盘:{d['open']} | 收盘:{d['close']} | 跌幅:{d['drop_rate']}%<br>"
        return {
            "desc": "<b>[策略四] 三日多重暴跌监控</b><br>日线策略：当日跌幅≤-10%，近3日存在单日大跌，且至少2根日线跌幅超6%。",
            "conditions": f"""
① 今日开盘价：{details.get('curr_open')}，实时现价：{details.get('curr_close')}，当日跌幅：{details.get('curr_drop')}% （要求 ≤ -10%）<br>
② 前3天内存在单日跌幅 ≤ -10%：{details.get('has_10drop_3d')}<br>
③ 前3天满足跌幅 ≤ -6% 的总天数：{details.get('count_6drop_3')} 天（要求 ≥ 2）<br>
④ 上一次触发价格：{details.get('last_signal_price', 0)}，其98%阈值：{details.get('price_threshold', 0)} (当前价≤该值)<br>
<hr/>
<b>近三日完整日线核对明细：</b><br>
{day_text}
            """
        }
    # 策略五 drop_5
    elif strategy_name == "drop_5":
        drop_20_list = "、".join(details.get('drop_10_percent_days_20_list', [])) or "无"
        return {
            "desc": "<b>[策略五] 20天内超跌触发策略</b><br>监控日线周期，捕捉20天内满足多重超跌条件的标的，要求当前价格创20天新低且低于关键大跌点的92%。",
            "conditions": f"""
① B点（当前日线）：{details.get('b_time_str', '无')}<br>
② B点开盘价：{details.get('b_open', 0)}，收盘价：{details.get('b_close', 0)}，日线跌幅：{details.get('b_drop', 0)}% (要求＜0，下跌状态)<br>
③ A点（B前10天内最近跌幅≤-10%）：{details.get('a_time_str', '无')}<br>
④ A点最低价：{details.get('a_low', 0)}，A点跌幅：{details.get('a_drop', 0)}% (≤-10%)<br>
⑤ A点最低价92%：{details.get('a_low_92', 0)}，当前B价：{details.get('current_price_b', 0)} (≤该值)<br>
⑥ 最近20天内最低价：{details.get('min_20d_price', 0)} (当前B价＝该值)<br>
⑦ B前20天内跌幅≤-10%的天数：{details.get('drop_10_percent_days_20_count', 0)} 天（要求≤3）<br>
⑧ B前20天内跌幅≤-10%的日期列表：{drop_20_list}<br>
⑨ 上一次触发价格：{details.get('last_trigger_price', 0)}，其98%阈值：{details.get('last_98_val', 0)} (当前价≤该值)
            """
        }
    # 策略六 drop_6
    elif strategy_name == "drop_6":
        return {
            "desc": "<b>[策略六] 两日急跌20天多重超跌</b><br>日线策略：近两日出现-12%大跌，20天内至少4根-5%阴线，现价创20日新低且低于大跌A点92%。",
            "conditions": f"""
① B当前日线日期：{details.get('b_time_str', '无')}，开盘{details.get('b_open',0)}，收盘{details.get('b_close',0)}，当日跌幅{details.get('b_drop',0)}%（下跌）<br>
② A点（前2日内≤-12%最近阴线）日期：{details.get('a_time_str','无')}，A最低价{details.get('a_low',0)}，A跌幅{details.get('a_drop',0)}%<br>
③ A最低价92%阈值：{details.get('a_low_92',0)}，当前B价{details.get('current_price_b',0)}（≤阈值）<br>
④ 近20天最低价：{details.get('min_20d',0)}（当前价等于20天最低）<br>
⑤ 近20天跌幅≤-5%总根数：{details.get('count_drop5',0)}根（≥4），明细：{details.get('drop5_list','无')}<br>
⑥ 上一次触发价格：{details.get('last_trigger_price',0)}，其98%阈值：{details.get('last_98_val',0)}（当前价≤阈值）
            """
        }

    #策略七 drop_7

    elif strategy_name == "drop_7":
        return {
            "desc": "<b>[策略七] 20小时三级阶梯连跌探底策略</b><br>监控1小时周期，寻找20小时内A、B、C三段跌幅>=2%且中间伴随反弹震荡、当前D价格刷新20小时新低且低于上一触发价98%的标的。",
            "conditions": f"""
① A时刻：{details.get('a_time_str', '无')} (距今 {details.get('a_hours_ago', 0)} 小时 ≤20h) | A跌幅：{details.get('a_drop', 0)}% (≤-2%)<br>
② B时刻：{details.get('b_time_str', '无')} (距今 {details.get('b_hours_ago', 0)} 小时 ≤18h) | B跌幅：{details.get('b_drop', 0)}% (≤-2%)<br>
③ C时刻：{details.get('c_time_str', '无')} (距今 {details.get('c_hours_ago', 0)} 小时 ≤16h) | C跌幅：{details.get('c_drop', 0)}% (≤-2%)<br>
④ A与B之间、B与C之间均存在至少一根1H K线涨幅 ≥ 0.4%<br>
⑤ 当前D价格：{details.get('current_price_d', 0)} (≤ 近20小时最低价: {details.get('min_20h_price', 0)})<br>
⑥ 上一次触发价格：{details.get('last_trigger_price', 0)}，其98%阈值：{details.get('last_trigger_98', 0)} (当前价≤该值)
             """
        }
    # 其他未知策略兜底
    else:
        return {
            "desc": f"量化自定义检测策略: {strategy_name}",
            "conditions": f"当前价格 ({price}) 满足既定数学模型指标。"
        }


async def send_signal_email(exchange: str, symbol: str, strategy_name: str, price: float, strategy_details: dict = None):
    """统一邮件发送函数，全策略共用HTML模板"""
    now_cn = datetime.now().strftime("%Y-%m-%d %H:%M:%S 北京时间")
    detail_data = get_strategy_details(strategy_name, price, strategy_details)

    subject = f"🚨【量化报警】{strategy_name} | {symbol} @ {exchange.upper()}"
    html_content = f"""
<div style="font-family: 'Helvetica Neue', Helvetica, Arial, sans-serif; max-width: 600px; margin: 0 auto; padding: 20px; border: 1px solid #e5e7eb; border-radius: 12px; box-shadow: 0 4px 6px -1px rgba(0,0,0,0.05);">
    <div style="background: linear-gradient(135deg, #ef4444 0%, #b91c1c 100%); padding: 16px; text-align: center; color: #ffffff; font-size: 22px; font-weight: bold; border-radius: 8px 8px 0 0;">
        ⚠️ 量化策略实时买卖预警
    </div>
    <div style="padding: 20px; background-color: #fafafa;">
        <p style="color: #6b7280; font-size: 13px; margin-bottom: 20px;">⏱️ 触发时间：{now_cn}</p>
        <table style="width: 100%; border-collapse: collapse; margin-bottom: 20px; background: #ffffff; border-radius: 6px; overflow: hidden; border: 1px solid #e5e7eb;">
            <tr style="background-color: #f3f4f6;">
                <th style="padding: 12px; text-align: left; font-size: 14px; color: #374151; width: 35%;">核心要素</th>
                <th style="padding: 12px; text-align: left; font-size: 14px; color: #374151;">监控快照</th>
            </tr>
            <tr>
                <td style="padding: 12px; border-bottom: 1px solid #e5e7eb; font-weight: bold; color: #4b5563;">交易币种</td>
                <td style="padding: 12px; border-bottom: 1px solid #e5e7eb; color: #111827; font-size: 16px; font-weight: bold; color: #dc2626;">{symbol}</td>
            </tr>
            <tr>
                <td style="padding: 12px; border-bottom: 1px solid #e5e7eb; font-weight: bold; color: #4b5563;">所属交易所</td>
                <td style="padding: 12px; border-bottom: 1px solid #e5e7eb; color: #111827; text-transform: uppercase;">{exchange}</td>
            </tr>
            <tr>
                <td style="padding: 12px; border-bottom: 1px solid #e5e7eb; font-weight: bold; color: #4b5563;">当前监控价</td>
                <td style="padding: 12px; border-bottom: 1px solid #e5e7eb; color: #059669; font-size: 16px; font-weight: bold;">{price}</td>
            </tr>
        </table>
        <div style="background: #ffffff; padding: 15px; border-radius: 6px; border-left: 4px solid #3b82f6; margin-bottom: 15px; border: 1px solid #e5e7eb;">
            <h4 style="margin: 0 0 8px 0; color: #1d4ed8; font-size: 15px;">📜 策略描述</h4>
            <p style="margin: 0; color: #374151; font-size: 13px; line-height: 1.5;">{detail_data['desc']}</p>
        </div>
        <div style="background: #ffffff; padding: 15px; border-radius: 6px; border-left: 4px solid #10b981; border: 1px solid #e5e7eb;">
            <h4 style="margin: 0 0 8px 0; color: #047857; font-size: 15px;">✅ 满足条件的数据指标</h4>
            <p style="margin: 0; color: #374151; font-size: 13px; line-height: 1.6;">{detail_data['conditions']}</p>
        </div>
    </div>
    <div style="text-align: center; padding: 12px; color: #9ca3af; font-size: 12px; background: #f3f4f6; border-radius: 0 0 8px;">
        本邮件由自动量化系统发出，请及时回测行情。
    </div>
</div>
    """
    # 读取配置收件邮箱
    emails_cfg = getattr(Config, "TO_EMAIL_STRATEGY", [])
    to_list = []
    if isinstance(emails_cfg, list):
        to_list = [str(e).strip() for e in emails_cfg if str(e).strip()]
    elif isinstance(emails_cfg, str):
        to_list = [e.strip() for e in emails_cfg.split(",") if e.strip()]
    elif emails_cfg:
        to_list = [str(emails_cfg).strip()]

    if to_list:
        await asyncio.to_thread(send_email_report, subject, html_content, to_emails=to_list)