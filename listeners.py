# listeners.py
import logging
from event_bus import event_bus
from email_sender import send_email_report

async def on_email_notification_handler(data: dict):
    """
    监听 notification.email 事件的回调函数
    data 格式: {"subject": str, "content": str, "to_emails": list}
    """
    subject = data.get("subject", "系统通知")
    content = data.get("content", "")
    to_emails = data.get("to_emails", [])

    if not content or not to_emails:
        logging.warning("⚠️ 收到发信请求，但正文或收件人为空，跳过发送")
        return

    try:
        # 异步调用发信（yagmail 的 IO 耗时被隔离在后台，不阻塞主线程）
        send_email_report(subject, content, to_emails=to_emails)
        logging.info(f"📬 [事件驱动] 邮件分发成功 -> {to_emails}")
    except Exception as e:
        logging.error(f"❌ 事件驱动邮件发送失败: {e}", exc_info=True)

def register_event_listeners():
    """注册通用基础事件监听器"""
    event_bus.subscribe("notification.email", on_email_notification_handler)