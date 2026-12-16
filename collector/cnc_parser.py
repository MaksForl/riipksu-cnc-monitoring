"""
Разбор JSON стендов ЧПУ (https://cnc.kovalev.team/get/3 и /get/5).

Структура ответа: {"data": [[<раздел>, [[<параметр>, <значение>], ...]], ...]}
Разделы: «Моточасы», «Канал 1», «Оси Канала N», при ошибке — «Ошибка_N».

Разбор выполняется по ИМЕНАМ разделов и параметров, а не по индексам:
при ошибке в ответе появляется раздел «Ошибка_1», и индексы следующих
разделов сдвигаются — разбор по именам от этого не ломается.

Проверка на примере:  python collector/cnc_parser.py samples/get5_error.json
"""

import json
import re
import sys
from datetime import datetime

# Статусы канала: русское/английское название -> единый код
STATUS_MAP = {
    "инит": "Init", "готов": "Ready", "загрузка": "Prepare",
    "готов к запуску": "ReadyForStart", "работа": "Run", "останов": "Paused",
    "ошибка": "Error", "движ. в дп": "GoToHp", "неакт": "Unknown",
}
# Режимы канала
MODE_MAP = {
    "неакт": "Inactive", "авто": "Auto", "пошаг": "Step", "стр. ввода": "MDI",
    "ручной": "Jog", "рефер": "Reference", "устан": "Manage", "возврат": "ReturnToContour",
}
# Коды -> подписи на русском для писем и дашборда (полными словами, без сокращений)
STATUS_RU = {"Init": "Инициализация", "Ready": "Готов", "Prepare": "Загрузка программы",
             "ReadyForStart": "Готов к запуску", "Run": "Работа", "Paused": "Останов",
             "Error": "Ошибка", "GoToHp": "Движение в исходную позицию",
             "Unknown": "Канал неактивен"}
MODE_RU = {"Inactive": "Не выбран", "Auto": "Автоматический", "Step": "Пошаговый",
           "MDI": "Ручной ввод команд", "Jog": "Ручной", "Reference": "Выход в нулевую точку",
           "Manage": "Наладка", "ReturnToContour": "Возврат на контур", "Manual": "Ручной"}


def _normalize(value, mapping):
    """Приводит статус/режим к единому коду. Неизвестное значение остаётся как есть."""
    if value is None:
        return None
    key = value.strip().lower().rstrip(".")
    if key in mapping:
        return mapping[key]
    # английские названия уже являются кодами (Run, Auto, ...)
    for code in mapping.values():
        if code.lower() == key:
            return code
    return value.strip()


def hms_to_seconds(text):
    """'418:3:58' или '001:01:35' -> секунды."""
    if not text:
        return None
    parts = text.strip().split(":")
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return None
    while len(nums) < 3:
        nums.insert(0, 0)
    h, m, s = nums[-3:]
    return h * 3600 + m * 60 + s


def to_float(text):
    """'24,99062 мм' -> 24.99062 ; '52%' -> 52.0"""
    if text is None:
        return None
    match = re.search(r"-?\d+(?:[.,]\d+)?", str(text))
    return float(match.group().replace(",", ".")) if match else None


def to_int(text):
    value = to_float(text)
    return int(value) if value is not None else None


def parse_cnc_time(text):
    """'22.11.2024 7:04:23' -> datetime (время ошибки по часам ЧПУ)."""
    try:
        return datetime.strptime(text.strip(), "%d.%m.%Y %H:%M:%S")
    except (ValueError, AttributeError):
        return None


def parse(payload):
    """
    Принимает JSON (dict или строку), возвращает словарь:
      state  — основные параметры (для таблицы cnc_state)
      axes   — список (канал, ось, положение_мм) (для cnc_axis)
      errors — список ошибок (для cnc_error)
    """
    if isinstance(payload, str):
        payload = json.loads(payload)

    sections = {}
    for item in payload.get("data", []):
        if isinstance(item, list) and len(item) == 2:
            name, params = item
            sections[name] = {p[0]: p[1] for p in params if isinstance(p, list) and len(p) == 2}

    hours = sections.get("Моточасы", {})
    ch1 = sections.get("Канал 1", {})
    status_raw = ch1.get("Статус канала")
    mode_raw = ch1.get("Режим канала")

    axes = []
    errors = []
    for name, params in sections.items():
        m_axes = re.match(r"Оси Канала (\d+)", name)
        if m_axes:
            channel = int(m_axes.group(1))
            for key, value in params.items():
                axis = key.replace("Перемещение по оси", "").strip()
                axes.append((channel, axis, to_float(value)))
        m_err = re.match(r"Ошибка_(\d+)", name)
        if m_err:
            errors.append({
                "error_index": int(m_err.group(1)),
                "channel": to_int(params.get("Ошибка на канале")),
                "error_number": params.get("Номер ошибки"),
                "error_time_cnc": parse_cnc_time(params.get("Время")),
                "error_text": params.get("Текст") or None,
                "description": params.get("Описание") or None,
                "action": params.get("Что сделать") or None,
            })

    status = _normalize(status_raw, STATUS_MAP)
    state = {
        "core_time_total_s": hms_to_seconds(hours.get("Время работы ядра (всего)")),
        "core_time_current_s": hms_to_seconds(hours.get("Время работы ядра (текущее)")),
        "core_restarts": to_int(hours.get("Количество перезапусков ядра")),
        "channels_count": to_int(hours.get("Количество каналов")),
        "channel_time_total_s": hms_to_seconds(ch1.get("Время работы канала (всего)")),
        "channel_time_current_s": hms_to_seconds(ch1.get("Время работы канала (текущее)")),
        "channel_status": status,
        "channel_status_raw": status_raw,
        "channel_mode": _normalize(mode_raw, MODE_MAP),
        "channel_mode_raw": mode_raw,
        "program_time_s": hms_to_seconds(ch1.get("Время работы программы")),
        "program_percent": to_float(ch1.get("Процент выполнения программы")),
        "program": ch1.get("Программа"),
        "has_error": int(status == "Error" or bool(errors)),
    }
    return {"state": state, "axes": axes, "errors": errors}


if __name__ == "__main__":
    for path in sys.argv[1:]:
        with open(path, encoding="utf-8") as f:
            result = parse(json.load(f))
        print(f"=== {path}")
        for k, v in result["state"].items():
            print(f"  {k:24} {v}")
        print(f"  осей: {len(result['axes'])}, пример: {result['axes'][:3]}")
        print(f"  ошибки: {result['errors']}")
