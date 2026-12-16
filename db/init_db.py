r"""
Создаёт базу cnc_monitoring и все таблицы: выполняет db/01_schema.sql и db/02_parsed.sql.
Запуск:  python db\init_db.py   (повторный запуск безопасен — ничего не удаляет)
"""
import sys
from pathlib import Path

import pymysql

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "collector"))
from common import DB_CFG  # noqa: E402

cfg = {k: v for k, v in DB_CFG.items() if k != "database"}
conn = pymysql.connect(**cfg, charset="utf8mb4", autocommit=True)
for name in ("01_schema.sql", "02_parsed.sql"):
    text = (Path(__file__).parent / name).read_text(encoding="utf-8")
    lines = [l for l in text.splitlines() if not l.strip().startswith("--")]
    statements = [s.strip() for s in "\n".join(lines).split(";") if s.strip()]
    with conn.cursor() as cur:
        for st in statements:
            cur.execute(st)
    print(f"{name}: выполнено команд {len(statements)}")
with conn.cursor() as cur:
    cur.execute("SHOW TABLES FROM cnc_monitoring")
    print("Таблицы:", ", ".join(r[0] for r in cur.fetchall()))
conn.close()
