"""
Уведомления оператору: письмо на почту (SMTP) и/или сообщение в Telegram.

Каналы включаются заполнением настроек в .env:
  почта:    SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASSWORD, MAIL_TO
  Telegram: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
Если канал не настроен или отправка не удалась, сборщик продолжает работу,
а причина пишется в журнал.

Отправка идёт в отдельном потоке через очередь, чтобы не задерживать опрос.

Включение/выключение БЕЗ перезапуска сборщика:
  notify_on.bat  — создаёт файл notify_on.flag, уведомления включены;
  notify_off.bat — удаляет его, уведомления выключены (по умолчанию).
События в таблицу event пишутся всегда, независимо от этого переключателя.

Защита от спама: события не отправляются по одному. Они копятся, и раз в
NOTIFY_DIGEST_MIN минут (по умолчанию 10) уходит ОДНО письмо-сводка со списком
всех событий за это время, у каждого — точное время.

Проверка каналов:  python collector/notifier.py
"""

import smtplib
import ssl
import threading
import time
from datetime import datetime
from email.message import EmailMessage

import requests

from common import ROOT, Db, env, log

SMTP_HOST = env("SMTP_HOST")
SMTP_PORT = int(env("SMTP_PORT", "465"))
SMTP_USER = env("SMTP_USER")
SMTP_PASSWORD = env("SMTP_PASSWORD")
MAIL_TO = env("MAIL_TO") or SMTP_USER
TG_TOKEN = env("TELEGRAM_BOT_TOKEN")
TG_CHAT = env("TELEGRAM_CHAT_ID")
FLAG_FILE = ROOT / "notify_on.flag"
DIGEST_SEC = float(env("NOTIFY_DIGEST_MIN", "10")) * 60
MAX_LINES = 60  # больше строк в одном письме не выводим


def send_email(subject: str, body: str) -> bool:
    if not (SMTP_HOST and SMTP_USER and SMTP_PASSWORD):
        return False
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = SMTP_USER
    msg["To"] = MAIL_TO
    msg.set_content(body)
    try:
        if SMTP_PORT == 465:
            with smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=20,
                                  context=ssl.create_default_context()) as smtp:
                smtp.login(SMTP_USER, SMTP_PASSWORD)
                smtp.send_message(msg)
        else:
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=20) as smtp:
                smtp.starttls(context=ssl.create_default_context())
                smtp.login(SMTP_USER, SMTP_PASSWORD)
                smtp.send_message(msg)
        log.info("Уведомление: письмо отправлено на %s", MAIL_TO)
        return True
    except Exception as exc:
        log.error("Уведомление: письмо не отправлено: %s", exc)
        return False


def send_telegram(text: str) -> bool:
    if not (TG_TOKEN and TG_CHAT):
        return False
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT, "text": text}, timeout=10)
        if resp.ok:
            log.info("Уведомление: сообщение в Telegram отправлено")
            return True
        log.error("Уведомление: Telegram ответил %s: %s", resp.status_code, resp.text[:200])
    except Exception as exc:
        log.error("Уведомление: Telegram недоступен: %s", exc)
    return False


class Notifier:
    """
    Сводные уведомления: события копятся в буфере, фоновый поток раз в
    DIGEST_SEC секунд отправляет одно письмо со списком событий за этот период.
    """

    def __init__(self):
        self.db = Db("notifier")
        self.buffer = []              # (event_id, subject, body)
        self.lock = threading.Lock()
        threading.Thread(target=self._worker, name="notifier", daemon=True).start()
        channels = [name for name, ok in (
            ("почта", SMTP_HOST and SMTP_USER and SMTP_PASSWORD),
            ("Telegram", TG_TOKEN and TG_CHAT)) if ok]
        log.info("Уведомления: каналы %s; сводка раз в %.0f мин",
                 ", ".join(channels) if channels else "не настроены", DIGEST_SEC / 60)

    def notify(self, event_id, subject: str, body: str):
        """Добавляет событие в ближайшую сводку (если уведомления включены)."""
        if not FLAG_FILE.exists():
            return
        with self.lock:
            self.buffer.append((event_id, subject, body))
        log.info("Уведомление: событие добавлено в сводку (%d в очереди)", len(self.buffer))

    def _worker(self):
        period_start = datetime.now()
        while True:
            time.sleep(DIGEST_SEC)
            with self.lock:
                batch, self.buffer = self.buffer, []
            period_end = datetime.now()
            if batch:
                self._send_digest(batch, period_start, period_end)
            period_start = period_end

    def _send_digest(self, batch, start, end):
        subject = (f"[Мониторинг ЧПУ] Сводка событий за {start:%H:%M}–{end:%H:%M}: "
                   f"{len(batch)} шт.")
        lines = [f"События с {start:%d.%m.%Y %H:%M} по {end:%H:%M}.", ""]
        for _, subj, body in batch[:MAX_LINES]:
            what = subj.replace("[Мониторинг ЧПУ] ", "")
            when, _, details = body.partition("\n")
            lines.append(f"{when} — {what}. {details}")
        if len(batch) > MAX_LINES:
            lines.append(f"... и ещё {len(batch) - MAX_LINES} событий (полный список — в журнале событий).")
        lines += ["", "Подробности — на дашборде, вкладка «События»."]
        text = "\n".join(lines)
        sent_mail = send_email(subject, text)
        sent_tg = send_telegram(f"{subject}\n\n{text}")
        if sent_mail or sent_tg:
            ids = [eid for eid, _, _ in batch if eid]
            for eid in ids:
                try:
                    self.db.insert("UPDATE event SET notified = 1 WHERE id = %s", (eid,))
                except Exception as exc:
                    log.error("Уведомление: не удалось отметить событие %s: %s", eid, exc)


if __name__ == "__main__":
    subject = "[Мониторинг ЧПУ] Проверка уведомлений"
    body = "Тестовое сообщение: канал уведомлений настроен и работает."
    print("Почта:   ", "отправлено" if send_email(subject, body) else "НЕ отправлено / не настроено")
    print("Telegram:", "отправлено" if send_telegram(f"{subject}\n\n{body}") else "НЕ отправлено / не настроено")
