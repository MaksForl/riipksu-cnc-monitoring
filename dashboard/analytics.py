"""
Аналитика по накопленным данным: статусы, режимы, программы, online/offline,
ошибки, программы демо ЧПУ, совпадения температуры и влажности.

Главный принцип: всё считается ПО ВРЕМЕНИ, а не по числу записей.
Каждый замер «действует» до следующего замера. Если следующий замер пришёл
позже чем через MAX_GAP_SEC (не было связи, сборщик стоял), замеру
приписывается только один период опроса, а время разрыва не засчитывается
никакому статусу — оно показывается отдельно как «нет данных».

Модуль не зависит от интерфейса: на вход — таблицы pandas, на выход — таблицы
и тексты выводов. Используется страницей «Аналитика» дашборда.
"""

import numpy as np
import pandas as pd

from dash_data import basename, fmt_hms

MAX_GAP_SEC = 20.0      # больший разрыв между замерами — «нет данных»
RESET_DROP = 30.0       # падение процента выполнения больше чем на 30 п.п. — новый прогон
SENSOR_TOLERANCE = pd.Timedelta(minutes=15)  # насколько далеко искать показание датчика


# ---------------------------------------------------------------------------
# Базовые функции
# ---------------------------------------------------------------------------
def sample_durations(ts: pd.Series, poll_sec: float = 5.0,
                     max_gap_sec: float = MAX_GAP_SEC) -> pd.Series:
    """Сколько секунд «действует» каждый замер: до следующего замера, если разрыв
    не больше max_gap_sec, иначе один период опроса."""
    gap = (ts.shift(-1) - ts).dt.total_seconds()
    return gap.where(gap <= max_gap_sec, poll_sec).fillna(poll_sec)


def gap_before(ts: pd.Series, max_gap_sec: float = MAX_GAP_SEC) -> pd.Series:
    """True для замеров, перед которыми был разрыв (не было данных)."""
    return ts.diff().dt.total_seconds().gt(max_gap_sec)


def shares(keys: pd.Series, dur: pd.Series, names: dict = None) -> pd.DataFrame:
    """Суммарное время и доля для каждого значения (статуса, режима, программы)."""
    g = dur.groupby(keys.fillna("—").astype(str)).sum()
    out = pd.DataFrame({"code": g.index, "seconds": g.values})
    out["name"] = [names.get(c, c) if names else c for c in out["code"]]
    total = out["seconds"].sum()
    out["share"] = (out["seconds"] / total * 100).round(1) if total else 0.0
    out["time"] = out["seconds"].map(fmt_hms)
    return out.sort_values("seconds", ascending=False).reset_index(drop=True)


def coverage(ts: pd.Series, dur: pd.Series) -> dict:
    """Наблюдаемое время, полный интервал и время без данных."""
    if ts.empty:
        return {"first": None, "last": None, "observed_s": 0.0, "span_s": 0.0, "nodata_s": 0.0}
    span = (ts.iloc[-1] - ts.iloc[0]).total_seconds() + float(dur.iloc[-1])
    observed = float(dur.sum())
    return {"first": ts.iloc[0], "last": ts.iloc[-1], "observed_s": observed,
            "span_s": span, "nodata_s": max(span - observed, 0.0)}


def pct(part: float, whole: float) -> float:
    return part / whole * 100 if whole else 0.0


# ---------------------------------------------------------------------------
# Стенды id3, id5
# ---------------------------------------------------------------------------
def program_table(d: pd.DataFrame, dur: pd.Series, gaps: pd.Series) -> pd.DataFrame:
    """Программы: время, когда программа была загружена, время её выполнения
    (статус «Работа») и число запусков."""
    prog = d["program"].fillna("—").astype(str)
    is_run = d["channel_status"].eq("Run")
    loaded = dur.groupby(prog).sum()
    run = dur[is_run].groupby(prog[is_run]).sum()
    starts = is_run & (~is_run.shift(fill_value=False) | prog.ne(prog.shift()) | gaps)
    launches = starts.groupby(prog).sum()
    t = pd.DataFrame({"loaded_s": loaded}).join(run.rename("run_s")).join(
        launches.rename("launches")).fillna(0).reset_index(names="program")
    t["launches"] = t["launches"].astype(int)
    t["loaded_share"] = t["loaded_s"] / t["loaded_s"].sum() * 100 if t["loaded_s"].sum() else 0.0
    t["run_share"] = t["run_s"] / t["run_s"].sum() * 100 if t["run_s"].sum() else 0.0
    t[["loaded_share", "run_share"]] = t[["loaded_share", "run_share"]].round(1)
    t["name"] = t["program"].map(basename)
    t["loaded_time"] = t["loaded_s"].map(fmt_hms)
    t["run_time"] = t["run_s"].map(fmt_hms)
    return t.sort_values(["run_s", "loaded_s"], ascending=False).reset_index(drop=True)


def online_offline(d: pd.DataFrame, dur: pd.Series, gaps: pd.Series,
                   threshold_s: float) -> pd.DataFrame:
    """
    Online / offline: для каждого замера — online или offline.
    Подряд идущие замеры с одинаковым «Временем работы ядра (текущим)» образуют
    блок; если блок длится не меньше threshold_s — стенд в это время offline.
    """
    core = d["core_time_current_s"]
    block = (core.ne(core.shift()) | gaps).cumsum()
    end = d["ts"] + pd.to_timedelta(dur, unit="s")
    first_ts = d["ts"].groupby(block).transform("first")
    last_end = end.groupby(block).transform("last")
    span = (last_end - first_ts).dt.total_seconds()
    out = pd.DataFrame({"ts": d["ts"], "block": block, "dur": dur,
                        "state": np.where(span >= threshold_s, "offline", "online")})
    return out


def offline_episodes(oo: pd.DataFrame) -> pd.DataFrame:
    off = oo[oo["state"] == "offline"]
    if off.empty:
        return pd.DataFrame(columns=["start", "end", "duration_s", "duration"])
    ep = off.groupby("block").agg(start=("ts", "first"), last=("ts", "last"),
                                  duration_s=("dur", "sum")).reset_index(drop=True)
    ep["end"] = ep["start"] + pd.to_timedelta(ep["duration_s"], unit="s")
    ep["duration"] = ep["duration_s"].map(fmt_hms)
    return ep[["start", "end", "duration_s", "duration"]]


def attach_sensors(occ: pd.DataFrame, sensors: pd.DataFrame) -> pd.DataFrame:
    """Температура и влажность, ближайшие по времени к началу ошибки."""
    occ = occ.sort_values("start")
    for quantity, col in (("temperature", "temp"), ("humidity", "hum")):
        s = sensors[sensors["quantity"] == quantity][["ts", "value"]].dropna().sort_values("ts")
        if s.empty or occ.empty:
            occ[col] = np.nan
            continue
        m = pd.merge_asof(occ[["start"]], s.rename(columns={"ts": "start", "value": col}),
                          on="start", direction="nearest", tolerance=SENSOR_TOLERANCE)
        occ[col] = m[col].values
    return occ


def error_occurrences(d: pd.DataFrame, dur: pd.Series, gaps: pd.Series,
                      errors: pd.DataFrame, sensors: pd.DataFrame) -> pd.DataFrame:
    """
    Ошибки: каждое возникновение ошибки (переход в ошибку) — одна строка:
    начало, длительность, номер и текст ошибки, программа, процент выполнения,
    температура и влажность в момент возникновения.
    """
    err = d["has_error"].fillna(0).astype(int).eq(1)
    if not err.any():
        return pd.DataFrame(columns=["start", "end", "duration_s", "numbers", "text", "action",
                                     "program", "percent", "temp", "hum"])
    starts = err & (~err.shift(fill_value=False) | gaps)
    occ_id = starts.cumsum()
    e = d[err].assign(occ=occ_id[err], dur=dur[err])
    occ = e.groupby("occ").agg(start=("ts", "first"), duration_s=("dur", "sum"),
                               program=("program", "first"),
                               percent=("program_percent", "first")).reset_index()
    occ["end"] = occ["start"] + pd.to_timedelta(occ["duration_s"], unit="s")

    if not errors.empty:
        m = errors.merge(e[["id", "occ"]], left_on="state_id", right_on="id")
        det = m.groupby("occ").agg(
            numbers=("error_number", lambda s: ", ".join(sorted({str(x) for x in s.dropna()}))),
            text=("error_text", "first"), action=("action", "first")).reset_index()
        occ = occ.merge(det, on="occ", how="left")
    for col in ("numbers", "text", "action"):
        if col not in occ.columns:
            occ[col] = None
    occ["numbers"] = occ["numbers"].fillna("").replace("", "без номера")
    occ = attach_sensors(occ, sensors)
    return occ.drop(columns=["occ"]).sort_values("start", ascending=False).reset_index(drop=True)


def stand_analysis(states: pd.DataFrame, errors: pd.DataFrame, sensors: pd.DataFrame,
                   threshold_s: float, poll_sec: float, status_ru: dict, mode_ru: dict) -> dict:
    """Все расчёты по одному стенду."""
    d = states.sort_values("ts").reset_index(drop=True)
    if d.empty:
        return {"empty": True}
    dur = sample_durations(d["ts"], poll_sec)
    gaps = gap_before(d["ts"])
    cov = coverage(d["ts"], dur)

    oo = online_offline(d, dur, gaps, threshold_s)
    online_s = float(oo.loc[oo["state"] == "online", "dur"].sum())
    offline_s = float(oo.loc[oo["state"] == "offline", "dur"].sum())

    occ = error_occurrences(d, dur, gaps, errors, sensors)
    by_number = pd.DataFrame(columns=["numbers", "count", "seconds", "text"])
    if not occ.empty:
        by_number = occ.groupby("numbers").agg(
            count=("start", "size"), seconds=("duration_s", "sum"),
            text=("text", "first")).reset_index().sort_values("count", ascending=False)

    return {
        "empty": False, "coverage": cov,
        "status": shares(d["channel_status"], dur, status_ru),
        "mode": shares(d["channel_mode"], dur, mode_ru),
        "programs": program_table(d, dur, gaps),
        "online_s": online_s, "offline_s": offline_s, "oo": oo,
        "offline_episodes": offline_episodes(oo),
        "errors": occ, "errors_by_number": by_number,
        "error_time_s": float(dur[d["has_error"].fillna(0).astype(int).eq(1)].sum()),
    }


# ---------------------------------------------------------------------------
# Демо ЧПУ
# ---------------------------------------------------------------------------
def demo_program_frame(grid: pd.DataFrame, program_msgs: pd.DataFrame) -> pd.DataFrame:
    """
    Сетка времени — сообщения о проценте выполнения (они идут часто).
    К каждому моменту приписывается программа из последнего сообщения
    cnc/lathe/program до этого момента.
    """
    if grid.empty:
        return pd.DataFrame(columns=["ts", "percent", "program"])
    g = grid[["ts", "value"]].rename(columns={"value": "percent"}).sort_values("ts")
    p = program_msgs[["ts", "payload"]].rename(columns={"payload": "program"}).sort_values("ts")
    if p.empty:
        g["program"] = "—"
        return g.reset_index(drop=True)
    m = pd.merge_asof(g, p, on="ts", direction="backward")
    m["program"] = m["program"].fillna("—").astype(str)
    return m.reset_index(drop=True)


def demo_runs(frame: pd.DataFrame, step_sec: float, max_gap_sec: float) -> pd.DataFrame:
    """
    Делит поток на прогоны программы. Новый прогон начинается при смене
    программы, при сбросе процента выполнения (падение больше RESET_DROP) или
    после разрыва в данных. Полный прогон — начался не выше 10 % и дошёл до 90 % и выше.
    Для неполных прогонов длительность полного цикла оценивается по скорости роста процента.
    """
    if frame.empty:
        return pd.DataFrame()
    f = frame.copy()
    f["dur"] = sample_durations(f["ts"], step_sec, max_gap_sec)
    p = f["percent"]
    new = (f["program"].ne(f["program"].shift()) | p.lt(p.shift() - RESET_DROP)
           | gap_before(f["ts"], max_gap_sec))
    f["run"] = new.cumsum()
    runs = f.groupby("run").agg(program=("program", "first"), start=("ts", "first"),
                                duration_s=("dur", "sum"), p_start=("percent", "first"),
                                p_end=("percent", "last"), p_max=("percent", "max"),
                                n=("ts", "size")).reset_index(drop=True)
    runs["complete"] = runs["p_start"].le(10) & runs["p_max"].ge(90) & runs["n"].ge(3)
    progress = runs["p_max"] - runs["p_start"]
    runs["estimate_s"] = (runs["duration_s"] * 100 / progress).where(progress >= 20)
    runs["duration"] = runs["duration_s"].map(fmt_hms)
    return runs


def demo_program_summary(runs: pd.DataFrame) -> pd.DataFrame:
    if runs.empty:
        return pd.DataFrame()
    comp = runs[runs["complete"]]
    s = runs.groupby("program").agg(runs=("start", "size"), total_s=("duration_s", "sum"),
                                    est_mean_s=("estimate_s", "mean"))
    c = comp.groupby("program").agg(complete=("start", "size"),
                                    complete_mean_s=("duration_s", "mean"),
                                    complete_max_s=("duration_s", "max"))
    out = s.join(c).reset_index()
    out["complete"] = out["complete"].fillna(0).astype(int)
    for col in ("total_s", "est_mean_s", "complete_mean_s", "complete_max_s"):
        out[col.replace("_s", "")] = out[col].map(fmt_hms)
    key = out["complete_mean_s"].fillna(out["est_mean_s"])
    return out.assign(_key=key).sort_values("_key", ascending=False).drop(columns="_key") \
        .reset_index(drop=True)


def temp_hum_pairs(temp: pd.DataFrame, hum: pd.DataFrame, tolerance_s: float = 5.0):
    """Сопоставляет показания температуры и влажности по времени и отмечает
    совпадения: точное, с округлением до 0,1 и до целых."""
    if temp.empty or hum.empty:
        return pd.DataFrame(columns=["ts", "t", "h", "eq_exact", "eq_01", "eq_int"])
    t = temp[["ts", "value"]].rename(columns={"value": "t"}).dropna().sort_values("ts")
    h = hum[["ts", "value"]].rename(columns={"value": "h"}).dropna().sort_values("ts")
    m = pd.merge_asof(t, h, on="ts", direction="nearest",
                      tolerance=pd.Timedelta(seconds=tolerance_s)).dropna()
    m["eq_exact"] = m["t"].round(3).eq(m["h"].round(3))
    m["eq_01"] = m["t"].round(1).eq(m["h"].round(1))
    m["eq_int"] = m["t"].round(0).eq(m["h"].round(0))
    return m.reset_index(drop=True)


def equal_episodes(pairs: pd.DataFrame, flag: str, max_gap_sec: float = 30.0) -> pd.DataFrame:
    """Подряд идущие совпадения объединяются в один эпизод «с … по …»."""
    x = pairs[pairs[flag]] if flag in pairs else pairs.iloc[0:0]
    if x.empty:
        return pd.DataFrame(columns=["start", "end", "t", "h", "n"])
    grp = x["ts"].diff().dt.total_seconds().gt(max_gap_sec).cumsum()
    return x.groupby(grp).agg(start=("ts", "first"), end=("ts", "last"), t=("t", "first"),
                              h=("h", "first"), n=("ts", "size")).reset_index(drop=True)


def sensor_stats(series: pd.DataFrame, names: dict) -> pd.DataFrame:
    if series.empty:
        return pd.DataFrame()
    s = series.dropna(subset=["value"]).groupby("topic")["value"].agg(
        ["count", "min", "mean", "max"]).reset_index()
    s["name"] = s["topic"].map(names).fillna(s["topic"])
    return s.round(2)
