"""
Слой данных дашборда: SQL-запросы к БД и обработка таблиц (pandas).
Здесь нет ничего от интерфейса — модуль используется дашбордом и аналитикой.

Функция чтения передаётся снаружи: read(sql, params) -> DataFrame.
Это позволяет работать и с MySQL (через SQLAlchemy), и с тестовой БД.
"""

from datetime import datetime, timedelta
from decimal import Decimal

import pandas as pd

# ---------------------------------------------------------------------------
# Справочники для отображения
# ---------------------------------------------------------------------------
STATUS_COLORS = {  # статусы канала (код -> цвет)
    "Run": "#2E9E5B", "Ready": "#4C8BD8", "ReadyForStart": "#5FC0B0",
    "Prepare": "#7FB3E0", "Init": "#9A8FD0", "Paused": "#E0A030",
    "Error": "#D9433B", "GoToHp": "#B07AC0", "Unknown": "#9A9A9A",
}
MODE_COLORS = {  # режимы канала
    "Auto": "#3B7DD8", "Step": "#8E6CC4", "MDI": "#C47C3B", "Jog": "#C4A23B",
    "Reference": "#3BAAC4", "Manage": "#6C8E5A", "ReturnToContour": "#C45A8E",
    "Inactive": "#A0A0A0", "Manual": "#7A7A3B",
}
# Названия статусов и режимов для интерфейса (вместо сокращений «Инит», «Пошаг.» и т. п.)
STATUS_LABELS = {
    "Init": "Инициализация", "Ready": "Готов", "Prepare": "Загрузка программы",
    "ReadyForStart": "Готов к запуску", "Run": "Работа", "Paused": "Останов",
    "Error": "Ошибка", "GoToHp": "Движение в исходную позицию", "Unknown": "Канал неактивен",
}
MODE_LABELS = {
    "Inactive": "Не выбран", "Auto": "Автоматический", "Step": "Пошаговый",
    "MDI": "Ручной ввод команд", "Jog": "Ручной", "Reference": "Выход в нулевую точку",
    "Manage": "Наладка", "ReturnToContour": "Возврат на контур", "Manual": "Ручной",
}
# (название в интерфейсе, как пишет стенд, что означает)
STATUS_HELP = [
    ("Инициализация", "Инит / Init", "система ЧПУ запускается, канал ещё не готов к работе"),
    ("Готов", "Готов / Ready", "канал готов, программа не выполняется"),
    ("Загрузка программы", "Загрузка / Prepare", "программа загружается и проверяется перед запуском"),
    ("Готов к запуску", "Готов к запуску / ReadyForStart", "программа загружена и ждёт команды «Пуск»"),
    ("Работа", "Работа / Run", "программа выполняется"),
    ("Останов", "Останов / Paused", "выполнение программы приостановлено"),
    ("Ошибка", "Ошибка / Error", "возникла ошибка, станок остановлен"),
    ("Движение в исходную позицию", "Движ. в ДП / GoToHp",
     "оси едут в исходную (домашнюю) позицию"),
    ("Канал неактивен", "Неакт / Unknown", "канал не используется, статус не определён"),
]
MODE_HELP = [
    ("Автоматический", "Авто / Auto", "программа выполняется целиком без участия оператора"),
    ("Пошаговый", "Пошаг. / Step", "программа выполняется по одному кадру по команде оператора"),
    ("Ручной ввод команд", "Стр. ввода / MDI", "оператор вводит и сразу выполняет отдельные команды"),
    ("Ручной", "Ручной / Jog", "оператор перемещает оси кнопками со стойки"),
    ("Выход в нулевую точку", "Рефер. / Reference", "оси выходят в нулевую (референтную) точку"),
    ("Наладка", "Устан. / Manage", "режим наладки станка"),
    ("Возврат на контур", "Возврат / ReturnToContour",
     "инструмент возвращается на контур детали после останова"),
    ("Не выбран", "Неакт. / Inactive", "режим не выбран, канал не работает"),
]
EVENT_RU = {
    "error": "Ошибка", "error_cleared": "Ошибка снята", "offline": "Офлайн",
    "online": "Онлайн", "no_connection": "Нет связи",
    "connection_restored": "Связь восстановлена",
}
AXIS_ORDER = ["X", "Y", "Z", "B", "C", "S", "S2"]
LINEAR_AXES = ["X", "Y", "Z"]  # линейные оси, мм; остальные — поворотные оси и шпиндель


# ---------------------------------------------------------------------------
# Вспомогательные функции
# ---------------------------------------------------------------------------
def to_dt(series: pd.Series) -> pd.Series:
    """Приводит столбец времени к единому типу datetime64[ns]."""
    try:
        result = pd.to_datetime(series)
    except (ValueError, TypeError):
        result = pd.to_datetime(series, format="ISO8601")
    return result.astype("datetime64[ns]")


def fmt_hms(seconds) -> str:
    """Секунды -> 'Ч:ММ:СС' (часы могут быть больше 24)."""
    if seconds is None or pd.isna(seconds):
        return "—"
    seconds = int(seconds)
    h, rest = divmod(seconds, 3600)
    m, s = divmod(rest, 60)
    return f"{h}:{m:02d}:{s:02d}"


def basename(path) -> str:
    """'/NC/examples/05_08.nc' -> '05_08.nc'"""
    if path is None or (isinstance(path, float) and pd.isna(path)):
        return "—"
    return str(path).rstrip("/").split("/")[-1] or str(path)


def numeric_values(df: pd.DataFrame) -> pd.Series:
    """
    Числовое значение MQTT-сообщения: value_num, а если его нет —
    первое число из текста (например '45%' -> 45, '23,5' -> 23.5).
    """
    base = pd.to_numeric(df["value_num"], errors="coerce")
    extracted = (df["payload"].astype(str)
                 .str.extract(r"(-?\d+(?:[.,]\d+)?)", expand=False)
                 .str.replace(",", ".", regex=False))
    return base.fillna(pd.to_numeric(extracted, errors="coerce"))


def intervals(df: pd.DataFrame, col: str, poll_sec: float = 5.0,
              max_gap_sec: float = 20.0, now: datetime = None) -> pd.DataFrame:
    """
    Превращает последовательность замеров (ts, значение) в интервалы
    «значение держалось с start по end».

    Каждый замер действует до следующего замера. Если следующий замер
    пришёл позже чем через max_gap_sec (сборщик не работал / не было связи),
    интервал обрывается через poll_sec после замера — время разрыва
    ни одному значению не приписывается.

    Используется и для графиков, и для аналитики (время в каждом статусе).
    Возвращает столбцы: start, end, value, duration_s.
    """
    cols = ["start", "end", "value", "duration_s"]
    if df.empty:
        return pd.DataFrame(columns=cols)
    d = df[["ts", col]].sort_values("ts").reset_index(drop=True)
    d["value"] = d[col].fillna("—").astype(str)
    nxt = d["ts"].shift(-1)
    gap = (nxt - d["ts"]).dt.total_seconds()
    d["end"] = nxt.where(gap <= max_gap_sec, d["ts"] + pd.Timedelta(seconds=poll_sec))
    if now is not None:  # последний замер — до текущего момента, но не дольше разрыва
        last_gap = (pd.Timestamp(now) - d["ts"].iloc[-1]).total_seconds()
        if 0 <= last_gap <= max_gap_sec:
            d.loc[d.index[-1], "end"] = pd.Timestamp(now)
    # новый интервал — если сменилось значение или был разрыв
    new_group = (d["value"] != d["value"].shift()) | (d["ts"] != d["end"].shift())
    d["grp"] = new_group.cumsum()
    out = d.groupby("grp", sort=True).agg(start=("ts", "first"), end=("end", "last"),
                                          value=("value", "first")).reset_index(drop=True)
    out["duration_s"] = (out["end"] - out["start"]).dt.total_seconds()
    return out[cols]


def downsample(df: pd.DataFrame, value_col: str = "value", by: str = "topic",
               max_points: int = 2000) -> pd.DataFrame:
    """
    Прореживает длинные ряды для графиков: берёт каждую k-ю точку.
    Значения остаются настоящими (без усреднения), форма сигнала сохраняется.
    """
    if df.empty:
        return df
    parts = []
    for _, g in df.groupby(by, sort=False):
        if len(g) > max_points:
            step = -(-len(g) // max_points)  # округление вверх
            g = g.iloc[::step]
        parts.append(g)
    return pd.concat(parts, ignore_index=True)


def trajectory(series: pd.DataFrame, x_topic: str, z_topic: str,
               tolerance_s: float = 3.0, max_points: int = 2000) -> pd.DataFrame:
    """Сопоставляет по времени координаты X и Z (приходят отдельными сообщениями)."""
    x = series[series["topic"] == x_topic][["ts", "value"]].rename(columns={"value": "x"})
    z = series[series["topic"] == z_topic][["ts", "value"]].rename(columns={"value": "z"})
    if x.empty or z.empty:
        return pd.DataFrame(columns=["ts", "x", "z"])
    m = pd.merge_asof(x.sort_values("ts"), z.sort_values("ts"), on="ts",
                      direction="nearest", tolerance=pd.Timedelta(seconds=tolerance_s))
    return m.dropna().tail(max_points)


def _decimals_to_float(df: pd.DataFrame) -> pd.DataFrame:
    """DECIMAL из MySQL приходит как Decimal — переводим в float."""
    for c in df.columns:
        if df[c].dtype == object:
            sample = df[c].dropna()
            if not sample.empty and isinstance(sample.iloc[0], Decimal):
                df[c] = df[c].astype(float)
    return df


# ---------------------------------------------------------------------------
# Запросы к БД
# ---------------------------------------------------------------------------
class Repo:
    DATE_COLS = ("ts", "last_ts", "first_ts", "t0", "t1", "error_time_cnc")

    def __init__(self, read):
        self._read = read

    def read(self, sql: str, params: dict = None) -> pd.DataFrame:
        df = self._read(sql, params or {})
        for c in self.DATE_COLS:
            if c in df.columns:
                df[c] = to_dt(df[c])
        return _decimals_to_float(df)

    @staticmethod
    def _in(prefix: str, values):
        """Именованные параметры для IN (...): (':p0, :p1', {'p0':..,'p1':..})."""
        params = {f"{prefix}{i}": v for i, v in enumerate(values)}
        return ", ".join(":" + k for k in params), params

    # --- справочники ---
    def machines(self) -> pd.DataFrame:
        return self.read("SELECT id, code, name, source_type FROM machine ORDER BY id")

    def topics(self) -> pd.DataFrame:
        return self.read("SELECT topic, machine_id, quantity, unit, description "
                         "FROM topic_map ORDER BY topic")

    # --- стенды ЧПУ ---
    def latest_state(self, machine_id: int, until: datetime = None):
        """Последнее состояние стенда (или последнее не позже момента until)."""
        params = {"mid": machine_id}
        cond = self._until("ts", until, params)
        order = "ts DESC" if until is not None else "id DESC"
        df = self.read(f"SELECT * FROM cnc_state WHERE machine_id = :mid{cond} "
                       f"ORDER BY {order} LIMIT 1", params)
        return None if df.empty else df.iloc[0]

    @staticmethod
    def _until(column: str, until, params: dict) -> str:
        """Условие «не позже until» (если граница задана)."""
        if until is None:
            return ""
        params["until"] = until
        return f" AND {column} <= :until"

    def states(self, machine_id: int, since: datetime, until: datetime = None) -> pd.DataFrame:
        params = {"mid": machine_id, "since": since}
        cond = self._until("ts", until, params)
        return self.read(
            "SELECT id, ts, channel_status, channel_mode, program, program_percent, "
            "program_time_s, core_time_current_s, core_time_total_s, channel_time_total_s, "
            f"has_error FROM cnc_state WHERE machine_id = :mid AND ts >= :since{cond} ORDER BY ts",
            params)

    def state_axes(self, state_id: int) -> pd.DataFrame:
        return self.read("SELECT channel, axis, position_mm FROM cnc_axis "
                         "WHERE state_id = :sid ORDER BY channel, axis", {"sid": state_id})

    def axes_series(self, machine_id: int, since: datetime, channel: int = 1,
                    until: datetime = None) -> pd.DataFrame:
        params = {"mid": machine_id, "since": since, "ch": channel}
        cond = self._until("s.ts", until, params)
        return self.read(
            "SELECT s.ts, a.axis, a.position_mm FROM cnc_state s "
            "JOIN cnc_axis a ON a.state_id = s.id "
            f"WHERE s.machine_id = :mid AND s.ts >= :since{cond} AND a.channel = :ch ORDER BY s.ts",
            params)

    def state_errors(self, state_id: int) -> pd.DataFrame:
        return self.read("SELECT error_number, channel, error_text, description, action, "
                         "error_time_cnc FROM cnc_error WHERE state_id = :sid "
                         "ORDER BY error_index", {"sid": state_id})

    def link_status(self, machine_id: int, now: datetime, poll_sec: float = 5.0,
                    offline_sec: float = 30.0) -> dict:
        """
        Состояние связи со стендом:
          nodata  — свежих опросов нет (сборщик не работает);
          noconn  — последний запрос к стенду не прошёл;
          offline — время работы ядра не меняется offline_sec секунд;
          online  — всё в порядке.
        """
        raw = self.read("SELECT ts, http_ok, error_text, latency_ms FROM raw_json "
                        "WHERE machine_id = :mid ORDER BY id DESC LIMIT 1", {"mid": machine_id})
        if raw.empty:
            return {"code": "nodata", "label": "Нет данных", "color": "gray",
                    "detail": "опросов ещё не было"}
        r = raw.iloc[0]
        age = (pd.Timestamp(now) - r["ts"]).total_seconds()
        if age > 3 * poll_sec + 10:
            return {"code": "nodata", "label": "Нет свежих данных", "color": "gray",
                    "detail": f"последний опрос {int(age)} с назад — сборщик запущен?"}
        if not int(r["http_ok"]):
            return {"code": "noconn", "label": "Нет связи", "color": "red",
                    "detail": str(r["error_text"])[:150]}
        rec = self.read(
            "SELECT MIN(core_time_current_s) AS cmin, MAX(core_time_current_s) AS cmax, "
            "MIN(ts) AS t0, MAX(ts) AS t1, COUNT(*) AS n FROM cnc_state "
            "WHERE machine_id = :mid AND ts >= :since",
            {"mid": machine_id, "since": now - timedelta(seconds=offline_sec + poll_sec)})
        latency = f"отклик {int(r['latency_ms'])} мс" if pd.notna(r["latency_ms"]) else ""
        if not rec.empty and int(rec.iloc[0]["n"] or 0) >= 2:
            c = rec.iloc[0]
            span = (c["t1"] - c["t0"]).total_seconds()
            if c["cmin"] == c["cmax"] and span >= offline_sec - poll_sec:
                return {"code": "offline", "label": "Офлайн", "color": "orange",
                        "detail": f"время работы ядра не меняется {int(span)} с"}
        return {"code": "online", "label": "Онлайн", "color": "green", "detail": latency}

    # --- MQTT ---
    def topic_overview(self) -> pd.DataFrame:
        """По каждому топику: число сообщений, время и значение последнего."""
        df = self.read(
            "SELECT t.topic, t.machine_id, t.quantity, t.unit, t.description, "
            "s.n, s.last_ts, m.payload, m.value_num "
            "FROM topic_map t "
            "LEFT JOIN (SELECT topic, COUNT(*) AS n, MAX(id) AS last_id, MAX(ts) AS last_ts "
            "           FROM mqtt_message GROUP BY topic) s ON s.topic = t.topic "
            "LEFT JOIN mqtt_message m ON m.id = s.last_id ORDER BY t.topic")
        df["n"] = pd.to_numeric(df["n"], errors="coerce").fillna(0).astype(int)
        df["value"] = numeric_values(df)
        return df

    def mqtt_series(self, topics, since: datetime, until: datetime = None) -> pd.DataFrame:
        if not topics:
            return pd.DataFrame(columns=["ts", "topic", "payload", "value"])
        placeholders, params = self._in("t", topics)
        params["since"] = since
        cond = self._until("ts", until, params)
        df = self.read(f"SELECT ts, topic, payload, value_num FROM mqtt_message "
                       f"WHERE topic IN ({placeholders}) AND ts >= :since{cond} ORDER BY ts", params)
        df["value"] = numeric_values(df)
        return df

    # --- события ---
    def events(self, since: datetime, machine_ids=None, types=None, limit: int = 500,
               until: datetime = None):
        params = {"since": since, "lim": limit}
        sql = ("SELECT e.id, e.ts, e.machine_id, mc.code, mc.name, e.event_type, e.details, "
               "e.notified FROM event e JOIN machine mc ON mc.id = e.machine_id "
               "WHERE e.ts >= :since" + self._until("e.ts", until, params))
        if machine_ids:
            ph, p = self._in("m", machine_ids)
            sql += f" AND e.machine_id IN ({ph})"
            params.update(p)
        if types:
            ph, p = self._in("e", types)
            sql += f" AND e.event_type IN ({ph})"
            params.update(p)
        df = self.read(sql + " ORDER BY e.id DESC LIMIT :lim", params)
        df["event_ru"] = df["event_type"].map(EVENT_RU).fillna(df["event_type"])
        return df

    def max_event_id(self) -> int:
        df = self.read("SELECT MAX(id) AS id FROM event")
        v = df.iloc[0]["id"] if not df.empty else None
        return int(v) if v is not None and pd.notna(v) else 0

    def events_after(self, event_id: int) -> pd.DataFrame:
        df = self.read("SELECT e.id, e.ts, mc.code, mc.name, e.event_type, e.details "
                       "FROM event e JOIN machine mc ON mc.id = e.machine_id "
                       "WHERE e.id > :eid ORDER BY e.id", {"eid": event_id})
        df["event_ru"] = df["event_type"].map(EVENT_RU).fillna(df["event_type"])
        return df

    # --- сводка по сбору ---
    def totals(self) -> dict:
        df = self.read(
            "SELECT (SELECT COUNT(*) FROM mqtt_message) AS mqtt, "
            "(SELECT COUNT(*) FROM raw_json) AS polls, "
            "(SELECT COUNT(*) FROM raw_json WHERE http_ok = 0) AS polls_failed, "
            "(SELECT COUNT(*) FROM cnc_state) AS states, "
            "(SELECT COUNT(*) FROM event) AS events, "
            "(SELECT MIN(ts) FROM raw_json) AS first_ts, "
            "(SELECT MAX(ts) FROM raw_json) AS last_ts")
        return df.iloc[0].to_dict()

    # --- для аналитики ---
    def errors_since(self, machine_id: int, since: datetime, until: datetime = None) -> pd.DataFrame:
        params = {"mid": machine_id, "since": since}
        cond = self._until("ts", until, params)
        return self.read("SELECT state_id, error_number, channel, error_text, description, "
                         f"action FROM cnc_error WHERE machine_id = :mid AND ts >= :since{cond}",
                         params)

    def poll_counts(self, machine_id: int, since: datetime, until: datetime = None) -> dict:
        params = {"mid": machine_id, "since": since}
        cond = self._until("ts", until, params)
        df = self.read("SELECT http_ok, COUNT(*) AS n FROM raw_json "
                       f"WHERE machine_id = :mid AND ts >= :since{cond} GROUP BY http_ok", params)
        counts = {int(r.http_ok): int(r.n) for r in df.itertuples()}
        return {"ok": counts.get(1, 0), "fail": counts.get(0, 0)}

    # --- OPC UA ---
    def opcua(self, since: datetime, until: datetime = None) -> pd.DataFrame:
        params = {"since": since}
        cond = self._until("ts", until, params)
        return self.read("SELECT ts, node_id, display_name, value_num, value_text "
                         f"FROM opcua_value WHERE ts >= :since{cond} ORDER BY ts", params)

    def data_counts(self, since: datetime, until: datetime = None) -> dict:
        """Сколько записей в интервале: опросов стендов с ответом и сообщений MQTT."""
        params = {"since": since}
        cond = self._until("ts", until, params)
        a = self.read(f"SELECT COUNT(*) AS n FROM cnc_state WHERE ts >= :since{cond}", dict(params))
        b = self.read(f"SELECT COUNT(*) AS n FROM mqtt_message WHERE ts >= :since{cond}", dict(params))
        return {"stands": int(a.iloc[0]["n"]), "mqtt": int(b.iloc[0]["n"])}

    def availability(self, since: datetime, until: datetime = None) -> pd.DataFrame:
        """
        Наличие данных по часам: сколько опросов стендов с ответом (по каждому стенду)
        и сколько сообщений MQTT пришло в каждый час. Столбцы: hour, source, n.
        """
        p1, p2 = {"since": since}, {"since": since}
        c1, c2 = self._until("s.ts", until, p1), self._until("ts", until, p2)
        # SUBSTR(ts, 1, 13) -> 'ГГГГ-ММ-ДД ЧЧ': одинаково работает в MySQL и SQLite
        a = self.read("SELECT m.code AS source, SUBSTR(s.ts, 1, 13) AS hour_key, COUNT(*) AS n "
                      "FROM cnc_state s JOIN machine m ON m.id = s.machine_id "
                      f"WHERE s.ts >= :since{c1} GROUP BY m.code, SUBSTR(s.ts, 1, 13)", p1)
        b = self.read("SELECT 'MQTT' AS source, SUBSTR(ts, 1, 13) AS hour_key, COUNT(*) AS n "
                      f"FROM mqtt_message WHERE ts >= :since{c2} GROUP BY SUBSTR(ts, 1, 13)", p2)
        df = pd.concat([a, b], ignore_index=True)
        if df.empty:
            return pd.DataFrame(columns=["hour", "source", "n"])
        df["hour"] = pd.to_datetime(df["hour_key"].astype(str) + ":00:00", errors="coerce")
        df["n"] = pd.to_numeric(df["n"], errors="coerce").fillna(0).astype(int)
        return df.dropna(subset=["hour"])[["hour", "source", "n"]].sort_values(["hour", "source"])

    def data_bounds(self):
        """Первая и последняя метка времени в собранных данных (для выбора дат)."""
        df = self.read("SELECT MIN(ts) AS first_ts, MAX(ts) AS last_ts FROM mqtt_message")
        df2 = self.read("SELECT MIN(ts) AS first_ts, MAX(ts) AS last_ts FROM cnc_state")
        firsts = [d.iloc[0]["first_ts"] for d in (df, df2) if not d.empty and pd.notna(d.iloc[0]["first_ts"])]
        lasts = [d.iloc[0]["last_ts"] for d in (df, df2) if not d.empty and pd.notna(d.iloc[0]["last_ts"])]
        return (min(firsts) if firsts else None, max(lasts) if lasts else None)
