"""
Архив данных: подготовка таблиц за выбранный интервал времени
в читаемом виде (русские названия столбцов, понятные значения)
и выгрузка в файлы CSV (для Excel) и XLSX.

Функции не обращаются к БД и к Streamlit — получают готовые таблицы
из dash_data.Repo и возвращают таблицы для показа и выгрузки.
"""

from io import BytesIO

import pandas as pd

from dash_data import AXIS_ORDER, EVENT_RU, LINEAR_AXES, fmt_hms

# Шаг таблицы: все записи или средние значения за минуту / 5 минут / час
STEPS = {"Все записи": None, "1 минута": "1min", "5 минут": "5min", "1 час": "1h"}
MAX_GAP_SEC = 20.0  # разрыв между опросами больше этого — перерыв в данных


def _num(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def _pct_text(a, b) -> str:
    if pd.isna(a) and pd.isna(b):
        return "—"
    a = "—" if pd.isna(a) else f"{float(a):.0f}"
    b = "—" if pd.isna(b) else f"{float(b):.0f}"
    return a if a == b else f"{a} → {b}"


# ---------------------------------------------------------------------------
# Стенды: статус, режим, программа
# ---------------------------------------------------------------------------
def state_changes(states: pd.DataFrame, status_labels: dict, mode_labels: dict,
                  poll_sec: float = 5.0, max_gap_sec: float = MAX_GAP_SEC) -> pd.DataFrame:
    """
    Журнал состояний стенда: одна строка — промежуток, в котором не менялись
    статус, режим, программа и признак ошибки. Перерыв в данных (стенд не отвечал)
    тоже начинает новую строку и отмечается в примечании.
    """
    cols = ["Начало", "Конец", "Длительность", "Статус", "Режим", "Программа",
            "Выполнение, %", "Ошибка", "Примечание"]
    if states.empty:
        return pd.DataFrame(columns=cols)
    d = states.sort_values("ts").reset_index(drop=True)
    status = d["channel_status"].map(status_labels).fillna(d["channel_status"]).fillna("—")
    mode = d["channel_mode"].map(mode_labels).fillna(d["channel_mode"]).fillna("—")
    program = d["program"].fillna("—").astype(str)
    error = _num(d["has_error"]).fillna(0).astype(int).map({1: "да", 0: "нет"})
    key = status + "|" + mode + "|" + program + "|" + error

    nxt = d["ts"].shift(-1)
    gap_after = (nxt - d["ts"]).dt.total_seconds()
    end = nxt.where(gap_after <= max_gap_sec, d["ts"] + pd.Timedelta(seconds=poll_sec))
    gap_before = d["ts"].diff().dt.total_seconds() > max_gap_sec
    grp = ((key != key.shift()) | gap_before).cumsum()

    pct = _num(d["program_percent"])
    g = pd.DataFrame({"ts": d["ts"], "end": end, "status": status, "mode": mode,
                      "program": program, "error": error, "pct": pct,
                      "gap": gap_before, "grp": grp}).groupby("grp", sort=True)
    out = pd.DataFrame({
        "Начало": g["ts"].first(),
        "Конец": g["end"].last(),
        "Статус": g["status"].first(),
        "Режим": g["mode"].first(),
        "Программа": g["program"].first(),
        "pct0": g["pct"].first(),
        "pct1": g["pct"].last(),
        "Ошибка": g["error"].first(),
        "gap": g["gap"].first(),
    }).reset_index(drop=True)
    out["Длительность"] = ((out["Конец"] - out["Начало"]).dt.total_seconds()).map(fmt_hms)
    out["Выполнение, %"] = [_pct_text(a, b) for a, b in zip(out["pct0"], out["pct1"])]
    out["Примечание"] = out["gap"].map({True: "после перерыва в данных", False: ""})
    return out[cols]


def state_rows(states: pd.DataFrame, status_labels: dict, mode_labels: dict) -> pd.DataFrame:
    """Все опросы стенда подряд (одна строка — один ответ стенда)."""
    cols = ["Время", "Статус", "Режим", "Программа", "Выполнение, %",
            "Время работы программы", "Время работы ядра (текущее)", "Ошибка"]
    if states.empty:
        return pd.DataFrame(columns=cols)
    d = states.sort_values("ts")
    return pd.DataFrame({
        "Время": d["ts"],
        "Статус": d["channel_status"].map(status_labels).fillna(d["channel_status"]),
        "Режим": d["channel_mode"].map(mode_labels).fillna(d["channel_mode"]),
        "Программа": d["program"],
        "Выполнение, %": _num(d["program_percent"]),
        "Время работы программы": d["program_time_s"].map(fmt_hms),
        "Время работы ядра (текущее)": d["core_time_current_s"].map(fmt_hms),
        "Ошибка": _num(d["has_error"]).fillna(0).astype(int).map({1: "да", 0: "нет"}),
    }).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Стенды: положение осей
# ---------------------------------------------------------------------------
def _axis_order(columns) -> list:
    return [a for a in AXIS_ORDER if a in columns] + [a for a in columns if a not in AXIS_ORDER]


def axis_title(axis: str) -> str:
    return f"{axis}, мм" if axis in LINEAR_AXES else axis


def axes_wide(axes: pd.DataFrame, step: str = None) -> pd.DataFrame:
    """
    Положение осей канала 1 таблицей: строка — момент времени, столбцы — оси.
    С шагом (1min, 5min, 1h) — средние значения за каждый шаг.
    """
    if axes.empty:
        return pd.DataFrame(columns=["Время"])
    p = axes.pivot_table(index="ts", columns="axis", values="position_mm", aggfunc="first")
    p = p[_axis_order(list(p.columns))]
    if step:
        p = p.resample(step).mean().dropna(how="all")
    p = p.round(3)
    p.columns = [axis_title(a) for a in p.columns]
    p.index.name = "Начало шага" if step else "Время"
    return p.reset_index()


def axes_summary(axes: pd.DataFrame) -> pd.DataFrame:
    """
    Где были оси за интервал: положение в начале и в конце, минимум, максимум,
    размах и пройденный путь (для линейных осей X, Y, Z).
    """
    cols = ["Ось", "В начале", "В конце", "Мин", "Макс", "Размах", "Пройденный путь, мм"]
    if axes.empty:
        return pd.DataFrame(columns=cols)
    rows = []
    for axis in _axis_order(list(axes["axis"].unique())):
        v = _num(axes.loc[axes["axis"] == axis].sort_values("ts")["position_mm"]).dropna()
        if v.empty:
            continue
        linear = axis in LINEAR_AXES
        rows.append({
            "Ось": f"{axis} (линейная, мм)" if linear else f"{axis} (поворотная / шпиндель)",
            "В начале": round(v.iloc[0], 3), "В конце": round(v.iloc[-1], 3),
            "Мин": round(v.min(), 3), "Макс": round(v.max(), 3),
            "Размах": round(v.max() - v.min(), 3),
            "Пройденный путь, мм": round(v.diff().abs().sum(), 1) if linear else None,
        })
    return pd.DataFrame(rows, columns=cols)


def axes_path(axes: pd.DataFrame, a: str, b: str, max_points: int = 4000) -> pd.DataFrame:
    """Пары координат двух осей в один момент (для траектории в плоскости)."""
    p = axes[axes["axis"].isin([a, b])].pivot_table(index="ts", columns="axis",
                                                    values="position_mm", aggfunc="first")
    if a not in p.columns or b not in p.columns:
        return pd.DataFrame(columns=["ts", a, b])
    p = p[[a, b]].dropna().reset_index()
    if len(p) > max_points:
        p = p.iloc[::-(-len(p) // max_points)]
    return p


# ---------------------------------------------------------------------------
# MQTT: датчики и демо ЧПУ
# ---------------------------------------------------------------------------
def mqtt_table(series: pd.DataFrame, names: dict, step: str = None,
               text_topics=()) -> pd.DataFrame:
    """
    Сообщения MQTT за интервал.
    Без шага — все сообщения подряд: время, параметр, значение, текст сообщения.
    С шагом — строка на каждый шаг, столбцы — параметры (средние значения;
    для текстовых параметров, например программы, — последнее значение за шаг).
    """
    if series.empty:
        return pd.DataFrame(columns=["Время", "Параметр", "Значение", "Сообщение"])
    d = series.sort_values("ts").copy()
    d["name"] = d["topic"].map(names).fillna(d["topic"])
    if not step:
        return pd.DataFrame({"Время": d["ts"], "Параметр": d["name"],
                             "Значение": _num(d["value"]), "Сообщение": d["payload"],
                             "Топик": d["topic"]}).reset_index(drop=True)
    order = [names.get(t, t) for t in names if t in set(d["topic"])]
    num = d[~d["topic"].isin(text_topics)]
    parts = []
    if not num.empty:
        wide = num.pivot_table(index="ts", columns="name", values="value", aggfunc="mean")
        parts.append(wide.resample(step).mean())
    txt = d[d["topic"].isin(text_topics)]
    if not txt.empty:
        wide_t = txt.pivot_table(index="ts", columns="name", values="payload", aggfunc="last")
        parts.append(wide_t.resample(step).last())
    out = pd.concat(parts, axis=1).dropna(how="all")
    out = out[[c for c in order if c in out.columns]]
    for c in out.columns:
        if pd.api.types.is_numeric_dtype(out[c]):
            out[c] = out[c].round(2)
    out.index.name = "Начало шага"
    return out.reset_index()


# ---------------------------------------------------------------------------
# События
# ---------------------------------------------------------------------------
def events_table(ev: pd.DataFrame) -> pd.DataFrame:
    cols = ["Время", "Стенд", "Событие", "Подробности", "Письмо отправлено"]
    if ev.empty:
        return pd.DataFrame(columns=cols)
    d = ev.sort_values("ts")
    return pd.DataFrame({
        "Время": d["ts"], "Стенд": d["code"],
        "Событие": d["event_type"].map(EVENT_RU).fillna(d["event_type"]),
        "Подробности": d["details"],
        "Письмо отправлено": _num(d["notified"]).fillna(0).astype(int).map({1: "да", 0: "нет"}),
    }).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Наличие данных
# ---------------------------------------------------------------------------
def availability_view(av: pd.DataFrame, poll_sec: float = 5.0) -> pd.DataFrame:
    """
    Добавляет к почасовым счётчикам долю опросов с ответом (для стендов):
    за час при опросе раз в poll_sec секунд ожидается 3600 / poll_sec ответов.
    """
    if av.empty:
        return av.assign(pct=pd.Series(dtype=float))
    out = av.copy()
    expected = 3600.0 / poll_sec
    out["pct"] = (out["n"] / expected * 100).clip(upper=100).round(1)
    out.loc[out["source"] == "MQTT", "pct"] = None
    return out


def collected_ranges(av: pd.DataFrame) -> list:
    """
    Сплошные промежутки, когда шёл сбор (по часам): [(начало, конец), ...].
    Помогает выбрать интервал, за который данные точно есть.
    """
    if av.empty:
        return []
    hours = sorted(pd.to_datetime(av.loc[av["n"] > 0, "hour"]).unique())
    ranges, start, prev = [], None, None
    for h in hours:
        h = pd.Timestamp(h)
        if start is None:
            start = prev = h
        elif h - prev == pd.Timedelta(hours=1):
            prev = h
        else:
            ranges.append((start, prev + pd.Timedelta(hours=1)))
            start = prev = h
    if start is not None:
        ranges.append((start, prev + pd.Timedelta(hours=1)))
    return ranges


# ---------------------------------------------------------------------------
# Выгрузка
# ---------------------------------------------------------------------------
def _text_times(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for c in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[c]):
            out[c] = out[c].dt.strftime("%d.%m.%Y %H:%M:%S")
    return out


def to_csv_bytes(df: pd.DataFrame) -> bytes:
    """CSV, который Excel открывает двойным щелчком: «;» и десятичная запятая, UTF-8 с BOM."""
    return _text_times(df).to_csv(sep=";", decimal=",", index=False).encode("utf-8-sig")


def to_xlsx_bytes(df: pd.DataFrame, sheet: str = "Данные"):
    """Файл Excel (.xlsx); None — если библиотека openpyxl не установлена."""
    try:
        import openpyxl  # noqa: F401
        from openpyxl.utils import get_column_letter
    except ImportError:
        return None
    buf = BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet[:31], index=False)
        ws = writer.sheets[sheet[:31]]
        ws.freeze_panes = "A2"
        for i, col in enumerate(df.columns, start=1):
            is_time = pd.api.types.is_datetime64_any_dtype(df[col])
            if is_time:
                for cell in ws.iter_cols(min_col=i, max_col=i, min_row=2):
                    for c in cell:
                        c.number_format = "DD.MM.YYYY HH:MM:SS"
            sample = df[col].head(200)
            width = max([len(str(col))] + [len(str(v)) for v in sample if pd.notna(v)]) + 2
            ws.column_dimensions[get_column_letter(i)].width = min(max(width, 20 if is_time else 8), 60)
    return buf.getvalue()


def file_name(prefix: str, since, until, ext: str) -> str:
    return f"{prefix}_{since:%Y%m%d_%H%M}-{until:%Y%m%d_%H%M}.{ext}"
