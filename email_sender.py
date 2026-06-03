import yagmail
import logging
from config import Config

def send_email_report(subject: str, body: str, to_emails: list = None):
    """
    发送邮件（支持自定义收件人）
    """
    # 收件人优先级：传入 > 配置默认
    if to_emails and len(to_emails) > 0:
        target = [e.strip() for e in to_emails if e.strip()]
    else:
        target = [Config.TO_EMAIL] if Config.TO_EMAIL else []

    if not target:
        logging.warning("⚠️ 无有效收件人，跳过发送")
        return

    try:
        yag = yagmail.SMTP(
            user=Config.SMTP_EMAIL,
            password=Config.SMTP_PASSWORD,
            host=Config.SMTP_SERVER
        )
        yag.send(to=target, subject=subject, contents=body)
        logging.info(f"✅ 邮件发送成功 | 收件人：{target}")
    except Exception as e:
        logging.error(f"❌ 邮件发送失败：{str(e)}")