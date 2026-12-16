"""
Общие настройки и работа с БД для всех скриптов сборщика.
Настройки читаются из файла .env в корне проекта.
"""

import logging
import os
import time
from pathlib import Path

import pymysql

ROOT = Path(__file__).resolve().parent.parent


def load_env(path: Path) -> None:
    """Читает файл .env (строки вида КЛЮЧ=значение) в переменные окружения."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env(ROOT / ".env")


def env(key: str, default: str = "") -> str:
    return os.getenv(key, default)


DB_CFG = dict(
    host=env("MYSQL_HOST", "127.0.0.1"),
    port=int(env("MYSQL_PORT", "3306")),
    user=env("MYSQL_USER", "root"),
    password=env("MYSQL_PASSWORD"),
    database=env("MYSQL_DB", "cnc_monitoring"),
)

# Журнал: в консоль и в файл logs/collector.log
(ROOT / "logs").mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(threadName)s] %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(ROOT / "logs" / "collector.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("collector")


class Db:
    """
    Соединение с MySQL. У каждого потока своё (PyMySQL не потокобезопасен).
    При обрыве соединение пересоздаётся, запрос повторяется.
    """

    def __init__(self, name: str):
        self.name = name
        self.conn = None

    def _connect(self):
        self.conn = pymysql.connect(**DB_CFG, charset="utf8mb4", autocommit=True)
        log.info("БД: соединение '%s' установлено", self.name)

    def _run(self, action):
        for attempt in range(3):
            try:
                if self.conn is None:
                    self._connect()
                with self.conn.cursor() as cur:
                    return action(cur)
            except (pymysql.err.OperationalError, pymysql.err.InterfaceError) as exc:
                log.warning("БД '%s': ошибка соединения (%s), попытка %d",
                            self.name, exc, attempt + 1)
                self.conn = None
                time.sleep(2)
        raise RuntimeError("БД недоступна")

    def query(self, sql, args=None):
        """SELECT -> список строк."""
        def action(cur):
            cur.execute(sql, args)
            return cur.fetchall()
        return self._run(action)

    def insert(self, sql, args=None):
        """INSERT/UPDATE -> id вставленной строки."""
        def action(cur):
            cur.execute(sql, args)
            return cur.lastrowid
        return self._run(action)

    def insert_many(self, sql, rows):
        if not rows:
            return
        self._run(lambda cur: cur.executemany(sql, rows))
