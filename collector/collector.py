"""
Сборщик данных проекта «Мониторинг стендов ЧПУ».

Что делает:
  1) MQTT: подписывается на все топики из таблицы topic_map (демо-датчики,
     демо ЧПУ, датчики у стендов), каждое сообщение пишет в mqtt_message;
  2) JSON стендов: каждые POLL_SEC секунд опрашивает адреса из таблицы
     machine (source_type = 'json'):
       - ответ целиком -> raw_json (если запрос не прошёл — строка с http_ok = 0);
       - разобранные поля -> cnc_state, cnc_axis, cnc_error;
  3) события -> event:
       - ошибка на стенде / ошибка снята (+ уведомление на почту / в Telegram);
       - стенд офлайн / снова онлайн (время работы ядра не меняется дольше OFFLINE_SEC);
       - нет связи со стендом / связь восстановлена.

Запуск:  python collector/collector.py      (остановка: Ctrl+C)
"""

import json
import os
import threading
import time
from datetime import datetime

import paho.mqtt.client as mqtt
import requests

import cnc_parser
from common import Db, env, log
from notifier import Notifier

MQTT_HOST = env("MQTT_HOST", "91.240.87.171")
MQTT_PORT = int(env("MQTT_PORT", "1883"))
MQTT_USER = env("MQTT_USER")
MQTT_PASSWORD = env("MQTT_PASSWORD")
POLL_SEC = float(env("POLL_SEC", "5"))
HTTP_TIMEOUT = float(env("HTTP_TIMEOUT", "5"))
VERIFY_SSL = env("VERIFY_SSL", "1") != "0"
OFFLINE_SEC = float(env("OFFLINE_SEC", "30"))
NOTIFY_OFFLINE = env("NOTIFY_OFFLINE", "0") == "1"

stats = {"mqtt": 0, "json_ok": 0, "json_fail": 0, "events": 0}
stats_lock = threading.Lock()
stop_event = threading.Event()


def bump(key: str) -> None:
    with stats_lock:
        stats[key] += 1


def to_number(text: str):
    try:
        return float(text.strip().replace(",", "."))
    except (ValueError, AttributeError):
        return None


# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------
def start_mqtt(topics):
    db = Db("mqtt")

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("MQTT: брокер отклонил подключение: %s "
                      "(проверьте MQTT_USER / MQTT_PASSWORD)", reason_code)
            return
        client.subscribe([(t, 0) for t in topics])
        log.info("MQTT: подключено к %s:%s, подписка на %d топиков",
                 MQTT_HOST, MQTT_PORT, len(topics))

    def on_disconnect(client, userdata, flags, reason_code, properties):
        if not stop_event.is_set():
            log.warning("MQTT: соединение потеряно (%s), переподключение...", reason_code)

    def on_message(client, userdata, msg):
        text = msg.payload.decode("utf-8", errors="replace")[:1000]
        try:
            db.insert("INSERT INTO mqtt_message (ts, topic, payload, value_num) "
                      "VALUES (%s, %s, %s, %s)",
                      (datetime.now(), msg.topic, text, to_number(text)))
            bump("mqtt")
        except Exception as exc:  # сбор не должен останавливаться
            log.error("MQTT: не удалось записать сообщение %s: %s", msg.topic, exc)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"riipksu-collector-{os.getpid()}")
    if MQTT_USER:
        client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()  # отдельный поток, переподключение автоматическое
    return client


# ---------------------------------------------------------------------------
# Запись разобранного состояния стенда
# ---------------------------------------------------------------------------
def save_parsed(db: Db, raw_id: int, machine_id: int, ts: datetime, parsed: dict) -> int:
    s = parsed["state"]
    state_id = db.insert(
        "INSERT INTO cnc_state (raw_id, machine_id, ts, core_time_total_s, core_time_current_s, "
        "core_restarts, channels_count, channel_time_total_s, channel_time_current_s, "
        "channel_status, channel_status_raw, channel_mode, channel_mode_raw, "
        "program_time_s, program_percent, program, has_error) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
        (raw_id, machine_id, ts, s["core_time_total_s"], s["core_time_current_s"],
         s["core_restarts"], s["channels_count"], s["channel_time_total_s"],
         s["channel_time_current_s"], s["channel_status"], s["channel_status_raw"],
         s["channel_mode"], s["channel_mode_raw"], s["program_time_s"],
         s["program_percent"], s["program"], s["has_error"]))
    db.insert_many(
        "INSERT INTO cnc_axis (state_id, channel, axis, position_mm) VALUES (%s,%s,%s,%s)",
        [(state_id, ch, axis, pos) for ch, axis, pos in parsed["axes"]])
    db.insert_many(
        "INSERT INTO cnc_error (state_id, machine_id, ts, error_index, channel, error_number, "
        "error_time_cnc, error_text, description, action) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
        [(state_id, machine_id, ts, e["error_index"], e["channel"], e["error_number"],
          e["error_time_cnc"], e["error_text"], e["description"], e["action"])
         for e in parsed["errors"]])
    return state_id


# ---------------------------------------------------------------------------
# Отслеживание событий по каждому стенду
# ---------------------------------------------------------------------------
def status_text(s: dict) -> str:
    """Статус канала полным словом («Инициализация» вместо «Инит»)."""
    return cnc_parser.STATUS_RU.get(s["channel_status"]) or s["channel_status_raw"] or "—"


def mode_text(s: dict) -> str:
    return cnc_parser.MODE_RU.get(s["channel_mode"]) or s["channel_mode_raw"] or "—"


class MachineWatch:
    def __init__(self, machine_id: int, name: str, db: Db, notifier: Notifier):
        self.id, self.name, self.db, self.notifier = machine_id, name, db, notifier
        self.connected = None        # есть ли связь со стендом
        self.has_error = None        # был ли стенд в ошибке на прошлом опросе
        self.error_numbers = set()
        self.core_value = None       # последнее значение «Время работы ядра (текущее)»
        self.core_changed_at = None  # когда оно последний раз менялось
        self.offline = False

    def _event(self, ts, event_type, details, notify=False, subject=None):
        event_id = self.db.insert(
            "INSERT INTO event (ts, machine_id, event_type, details) VALUES (%s,%s,%s,%s)",
            (ts, self.id, event_type, details[:500] if details else None))
        bump("events")
        log.warning("Событие [%s] %s: %s", self.name, event_type, details)
        if notify:
            self.notifier.notify(event_id, subject, f"{ts:%d.%m.%Y %H:%M:%S}\n{details}")

    def sensors_text(self):
        """Последние температура и влажность с датчиков у этого стенда."""
        rows = self.db.query(
            "SELECT t.quantity, m.value_num, t.unit FROM topic_map t "
            "JOIN mqtt_message m ON m.id = (SELECT MAX(id) FROM mqtt_message WHERE topic = t.topic) "
            "WHERE t.machine_id = %s", (self.id,))
        names = {"temperature": "температура", "humidity": "влажность"}
        return ", ".join(f"{names.get(q, q)} {v:g} {u or ''}".strip()
                         for q, v, u in rows if v is not None) or "нет данных с датчиков"

    def on_connection(self, ts, ok: bool, err):
        if self.connected is not None and self.connected != ok:
            self._event(ts, "connection_restored" if ok else "no_connection", err)
        self.connected = ok

    def on_state(self, ts, parsed):
        s = parsed["state"]

        # --- ошибка ---
        numbers = {e["error_number"] for e in parsed["errors"]}
        if s["has_error"] and (not self.has_error or numbers - self.error_numbers):
            err_desc = "; ".join(
                f"ошибка №{e['error_number']} на канале {e['channel']}"
                + (f", {e['error_text']}" if e["error_text"] else "")
                + (f", что сделать: {e['action']}" if e["action"] else "")
                for e in parsed["errors"]) or "раздел ошибки отсутствует"
            details = (f"{self.name}: статус канала «{status_text(s)}», "
                       f"режим «{mode_text(s)}». {err_desc}. "
                       f"Программа {s['program']} ({s['program_percent'] or 0:g}%). "
                       f"Датчики: {self.sensors_text()}.")
            self._event(ts, "error", details, notify=True,
                        subject=f"[Мониторинг ЧПУ] ОШИБКА: {self.name}")
        elif not s["has_error"] and self.has_error:
            self._event(ts, "error_cleared",
                        f"{self.name}: ошибка снята, статус «{status_text(s)}»")
        self.has_error = bool(s["has_error"])
        self.error_numbers = numbers

        # --- онлайн / офлайн по времени работы ядра ---
        core = s["core_time_current_s"]
        if core != self.core_value:
            self.core_value, self.core_changed_at = core, ts
            if self.offline:
                self.offline = False
                self._event(ts, "online", f"{self.name}: время работы ядра снова меняется")
        elif (not self.offline and self.core_changed_at is not None
              and (ts - self.core_changed_at).total_seconds() >= OFFLINE_SEC):
            self.offline = True
            self._event(ts, "offline",
                        f"{self.name}: время работы ядра не меняется {OFFLINE_SEC:.0f} с",
                        notify=NOTIFY_OFFLINE,
                        subject=f"[Мониторинг ЧПУ] Офлайн: {self.name}")


# ---------------------------------------------------------------------------
# Опрос JSON стендов ЧПУ
# ---------------------------------------------------------------------------
def poll_json(machines, notifier):
    db = Db("json")
    session = requests.Session()
    watches = {m_id: MachineWatch(m_id, name, db, notifier) for m_id, _, name in machines}

    while not stop_event.is_set():
        cycle_start = time.monotonic()
        for m_id, url, _ in machines:
            ts = datetime.now()
            http_ok, status, latency, data, err = 0, None, None, None, None
            try:
                t0 = time.monotonic()
                resp = session.get(url, timeout=HTTP_TIMEOUT, verify=VERIFY_SSL)
                latency = int((time.monotonic() - t0) * 1000)
                status = resp.status_code
                if resp.ok:
                    try:
                        data = resp.json()
                        http_ok = 1
                    except ValueError:
                        err = "Ответ не JSON: " + resp.text[:300]
                else:
                    err = f"HTTP {status}: {resp.text[:300]}"
            except requests.exceptions.SSLError as exc:
                err = f"SSL: {exc}"[:500]
                log.error("Стенд %s: ошибка сертификата. Если повторяется, "
                          "поставьте VERIFY_SSL=0 в .env", m_id)
            except requests.RequestException as exc:
                err = f"{type(exc).__name__}: {exc}"[:500]

            watch = watches[m_id]
            try:
                raw_id = db.insert(
                    "INSERT INTO raw_json (ts, machine_id, http_ok, http_status, "
                    "latency_ms, payload, error_text) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (ts, m_id, http_ok, status, latency,
                     json.dumps(data, ensure_ascii=False) if data is not None else None, err))
                watch.on_connection(ts, bool(http_ok), err)
                if http_ok:
                    parsed = cnc_parser.parse(data)
                    save_parsed(db, raw_id, m_id, ts, parsed)
                    watch.on_state(ts, parsed)
            except Exception as exc:  # сбор не должен останавливаться
                log.error("Стенд %s: ошибка обработки: %s", m_id, exc)

            bump("json_ok" if http_ok else "json_fail")

        stop_event.wait(max(0.0, POLL_SEC - (time.monotonic() - cycle_start)))


# ---------------------------------------------------------------------------
# Точка входа
# ---------------------------------------------------------------------------
def main():
    log.info("Запуск сборщика. MQTT %s:%s, опрос JSON каждые %.0f с, порог офлайна %.0f с",
             MQTT_HOST, MQTT_PORT, POLL_SEC, OFFLINE_SEC)
    db = Db("main")
    topics = [row[0] for row in db.query("SELECT topic FROM topic_map")]
    machines = list(db.query(
        "SELECT id, source_address, name FROM machine WHERE source_type = 'json'"))
    log.info("Топики MQTT: %s", ", ".join(topics))
    log.info("Стенды JSON: %s", ", ".join(f"{m}={u}" for m, u, _ in machines))

    notifier = Notifier()
    client = start_mqtt(topics)
    poller = threading.Thread(target=poll_json, args=(machines, notifier),
                              name="json", daemon=True)
    poller.start()

    try:
        while True:
            time.sleep(60)
            with stats_lock:
                snapshot = dict(stats)
            log.info("Сводка с момента запуска: MQTT-сообщений %(mqtt)d, опросов JSON "
                     "успешно %(json_ok)d / неудачно %(json_fail)d, событий %(events)d", snapshot)
    except KeyboardInterrupt:
        log.info("Остановка сборщика...")
        stop_event.set()
        client.loop_stop()
        client.disconnect()
        poller.join(timeout=POLL_SEC + HTTP_TIMEOUT)
        log.info("Сборщик остановлен")


if __name__ == "__main__":
    main()
