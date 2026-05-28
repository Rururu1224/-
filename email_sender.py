import yagmail
import logging
from config import Config

def send_email_report(subject: str, body: str):

    try:
        yag = yagmail.SMTP(
            user=Config.SMTP_EMAIL,
            password=Config.SMTP_PASSWORD,
            host=Config.SMTP_SERVER
        )
        yag.send(
            to=Config.TO_EMAIL,
            subject=subject,
            contents=body
        )
        logging.info("邮件发送成功")
    except Exception as e:
        logging.error(f"邮件发送失败：{str(e)}")