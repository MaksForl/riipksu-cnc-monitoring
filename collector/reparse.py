"""
Повторный разбор уже сохранённых ответов стендов (raw_json -> cnc_state,
cnc_axis, cnc_error) для строк, которые ещё не разобраны.

Нужен, если сбор шёл первой версией сборщика (без разбора) или если
разбор понадобилось изменить: сырые данные хранятся целиком, поэтому
ничего не теряется.

Запуск:  python collector/reparse.py
"""

import cnc_parser
from collector import save_parsed
from common import Db, log

BATCH = 500


def main():
    db = Db("reparse")
    total, last_id = 0, 0
    while True:
        rows = db.query(
            "SELECT r.id, r.machine_id, r.ts, r.payload FROM raw_json r "
            "LEFT JOIN cnc_state s ON s.raw_id = r.id "
            "WHERE r.http_ok = 1 AND s.id IS NULL AND r.id > %s ORDER BY r.id LIMIT %s",
            (last_id, BATCH))
        if not rows:
            break
        last_id = rows[-1][0]
        for raw_id, machine_id, ts, payload in rows:
            try:
                save_parsed(db, raw_id, machine_id, ts, cnc_parser.parse(payload))
                total += 1
            except Exception as exc:
                log.error("raw_json id=%s: не удалось разобрать: %s", raw_id, exc)
        log.info("Разобрано записей: %d", total)
    log.info("Готово. Всего разобрано: %d", total)


if __name__ == "__main__":
    main()
