"""
Дашборд проекта «Мониторинг стендов ЧПУ» (Streamlit).

Разделы меню: стенды ЧПУ (обзор, id3, id5), данные MQTT-брокера (демо ЧПУ, датчики),
анализ и история (журнал событий, аналитика, архив данных), о системе.
Данные читаются из MySQL (база cnc_monitoring), которую заполняет сборщик.

Период данных выбирается в боковой панели: «последние N минут/часов» или
конкретный интервал «с даты-времени по дату-время» (исторические данные).

Обновление разделено на два независимых фрагмента страницы:
  - показатели (строка состояния, плитки, таблицы) — каждые 5 секунд;
  - графики — реже (по умолчанию раз в 30 секунд, выбирается в боковой панели;
    для интервала по датам это исторические данные),
    чтобы они не перерисовывались постоянно.
Строка состояния и графики имеют фиксированную высоту — при появлении
ошибки содержимое страницы не сдвигается.

Запуск:  start_dashboard.bat   или   streamlit run dashboard/app.py
"""

import base64
import os
import sys
from dataclasses import dataclass
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
for _p in (HERE, ROOT / "collector"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import analytics as an  # noqa: E402
import archive as ar  # noqa: E402
import dash_charts as dc  # noqa: E402
import dash_data as dd  # noqa: E402

STATUS_RU, MODE_RU = dd.STATUS_LABELS, dd.MODE_LABELS  # понятные русские названия


def load_env(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env(ROOT / ".env")
REFRESH_SEC = 5
POLL_SEC = float(os.getenv("POLL_SEC", "5"))
OFFLINE_SEC = float(os.getenv("OFFLINE_SEC", "30"))
RECENT = {"15 минут": 15, "1 час": 60, "3 часа": 180, "24 часа": 1440, "Весь период": None}
RECENT_TEXT = {"15 минут": "за последние 15 минут", "1 час": "за последний час",
               "3 часа": "за последние 3 часа", "24 часа": "за последние 24 часа",
               "Весь период": "за весь период сбора"}
PERIOD_MODES = ["Последние", "Интервал"]
PERIOD_KEYS = ("p_mode", "p_recent", "p_d1", "p_t1", "p_d2", "p_t2")
CHART_REFRESH = {"каждые 5 с": 5, "каждые 30 с": 30, "раз в минуту": 60, "вручную": None}
ALL_TIME = datetime(2000, 1, 1)

DEMO = {"x": "cnc/lathe/x", "z": "cnc/lathe/z", "program": "cnc/lathe/program",
        "percent": "cnc/lathe/programpercent", "temp": "cncmqtt/temp", "hum": "cncmqtt/hump"}
DEMO_SENSORS = ["demodata/temp", "demodata/hump"]
ROTARY_NOTE = ("X, Y, Z — линейные оси, мм. B, C — поворотные оси, S, S2 — шпиндели: "
               "для них значение — угловое положение (стенд передаёт его с подписью «мм»).")

# Убираем «затухание» элементов, которое Streamlit включает на время обновления
NO_FADE_CSS = """
<style>
[data-stale="true"] { opacity: 1 !important; transition: none !important; }
[data-testid="stElementContainer"] { transition: none !important; }
[data-testid="stAppDeployButton"], [data-testid="stMainMenu"], #MainMenu { display: none !important; }
[data-testid="stStatusWidget"] { visibility: hidden !important; }
.st-key-overview_cards { min-width: 1150px; }
[data-testid="stSidebar"][aria-expanded="true"] { min-width: 310px; }
/* Статус и режим — полными словами: значение переносится на вторую строку, а не обрезается */
.st-key-overview_cards [data-testid="stMetricValue"],
.st-key-stand_state [data-testid="stMetricValue"] {
  font-size: 1.45rem !important; line-height: 1.3 !important; min-height: 3.8rem; }
.st-key-overview_cards [data-testid="stMetricValue"] { font-size: 1.15rem !important; min-height: 3rem; }
.st-key-overview_cards [data-testid="stMetricValue"], .st-key-overview_cards [data-testid="stMetricValue"] *,
.st-key-stand_state [data-testid="stMetricValue"], .st-key-stand_state [data-testid="stMetricValue"] * {
  white-space: normal !important; overflow: visible !important; text-overflow: clip !important; }
[data-testid="stMain"] { overflow-x: auto; }
</style>
"""

ASSETS = HERE / "assets"


def show_svg(path: Path, max_width: int):
    """Показывает SVG-картинку (схему) по ширине страницы."""
    try:
        data = base64.b64encode(path.read_bytes()).decode("ascii")
    except OSError as exc:
        st.warning(f"Не найден файл {path.name}: {exc}")
        return
    st.markdown(f'<img src="data:image/svg+xml;base64,{data}" style="width:100%;'
                f'max-width:{max_width}px;border:1px solid #E3E3E3;border-radius:8px">',
                unsafe_allow_html=True)


st.set_page_config(page_title="Мониторинг стендов ЧПУ", page_icon="🛠️", layout="wide")


# ---------------------------------------------------------------------------
# Подключение к БД
# ---------------------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def get_repo() -> dd.Repo:
    url = URL.create(
        "mysql+pymysql",
        username=os.getenv("MYSQL_USER", "root"), password=os.getenv("MYSQL_PASSWORD", ""),
        host=os.getenv("MYSQL_HOST", "127.0.0.1"), port=int(os.getenv("MYSQL_PORT", "3306")),
        database=os.getenv("MYSQL_DB", "cnc_monitoring"), query={"charset": "utf8mb4"})
    engine = create_engine(url, pool_pre_ping=True, pool_recycle=1800)

    def read(sql, params):
        with engine.connect() as conn:
            return pd.read_sql(text(sql), conn, params=params)

    return dd.Repo(read)


@st.cache_data(ttl=30, show_spinner=False)
def cached_totals(_repo) -> dict:
    return _repo.totals()


# ---------------------------------------------------------------------------
# Вспомогательные функции интерфейса
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Period:
    """Период данных, выбранный в боковой панели."""
    since: datetime
    until: Optional[datetime]  # None — «до текущего момента»
    text: str                  # «за последний час», «с 23.11.2026 12:00 по 23.11.2026 14:00»
    key: tuple                 # ключ для кэша расчётов

    @property
    def fixed(self) -> bool:
        """Задан ли конкретный интервал (исторические данные)."""
        return self.until is not None

    @property
    def end(self) -> datetime:
        return self.until if self.until is not None else datetime.now()


def period_bounds(key: tuple):
    """Начало и конец периода по ключу: ("range", с, по) или ("recent", "1 час")."""
    if key[0] == "range":
        return key[1], key[2]
    minutes = RECENT.get(key[1])
    return (datetime.now() - timedelta(minutes=minutes) if minutes else ALL_TIME), None


def current_period() -> Period:
    ss = st.session_state
    if ss.get("p_mode") == "Интервал" and all(ss.get(k) is not None for k in PERIOD_KEYS[2:]):
        a = datetime.combine(ss["p_d1"], ss["p_t1"]).replace(second=0, microsecond=0)
        b = datetime.combine(ss["p_d2"], ss["p_t2"]).replace(second=0, microsecond=0)
        a, b = min(a, b), max(a, b)
        if b == a:
            b = a + timedelta(minutes=1)
        return Period(a, b, f"с {a:%d.%m.%Y %H:%M} по {b:%d.%m.%Y %H:%M}", ("range", a, b))
    label = ss.get("p_recent", "1 час")
    if label not in RECENT:
        label = "1 час"
    return Period(period_bounds(("recent", label))[0], None, RECENT_TEXT[label], ("recent", label))


@st.cache_data(ttl=30, show_spinner=False)
def cached_bounds(_repo):
    return _repo.data_bounds()


@st.cache_data(ttl=30, show_spinner=False)
def cached_counts(_repo, key: tuple) -> dict:
    return _repo.data_counts(*period_bounds(key))


@st.cache_data(ttl=60, show_spinner=False)
def cached_availability(_repo, key: tuple) -> pd.DataFrame:
    return _repo.availability(*period_bounds(key))


def _round_minutes(t: datetime, step: int = 15, up: bool = False) -> datetime:
    t = t.replace(second=0, microsecond=0)
    extra = t.minute % step
    if extra:
        t = t + timedelta(minutes=step - extra) if up else t - timedelta(minutes=extra)
    return t


def _whole_day():
    """Кнопка «Весь день»: интервал с 00:00 до 23:59 выбранной даты начала."""
    ss = st.session_state
    ss["p_d2"] = ss.get("p_d1")
    ss["p_t1"], ss["p_t2"] = dtime(0, 0), dtime(23, 59)
    _fresh_data()


def _fresh_data():
    """Сбрасывает сохранённые расчёты: графики, аналитика и архив читаются из БД заново."""
    st.cache_data.clear()


def sidebar_period(repo: dd.Repo):
    """
    Выбор периода данных в боковой панели. Новый период применяется кнопкой
    «Применить». Даты можно выбрать только внутри диапазона, где данные есть;
    если в выбранном интервале данных нет — предупреждение с подсказкой.
    """
    ss = st.session_state
    ss.setdefault("p_mode", "Последние")
    ss.setdefault("p_recent", "1 час")
    first, last = cached_bounds(repo)
    now = datetime.now()
    first = pd.Timestamp(first).to_pydatetime() if first is not None else now
    last = pd.Timestamp(last).to_pydatetime() if last is not None else now
    if "p_d1" not in ss:  # по умолчанию — последний час собранных данных
        end = min(_round_minutes(last, up=True), datetime.combine(last.date(), dtime(23, 59)))
        start = max(end - timedelta(hours=1), _round_minutes(first))
        ss.update(p_d1=start.date(), p_t1=start.time(), p_d2=end.date(), p_t2=end.time())
    for k in ("p_d1", "p_d2"):  # даты — только внутри диапазона, где есть данные
        ss[k] = min(max(ss[k], first.date()), last.date())

    st.markdown("**Период данных**")
    mode = st.radio("Период данных", PERIOD_MODES, key="p_mode", horizontal=True,
                    label_visibility="collapsed", on_change=_fresh_data,
                    help="«Последние» — скользящее окно до текущего момента. "
                         "«Интервал» — конкретные дата и время начала и конца "
                         "(исторические данные).")
    with st.form("period_form", border=False):
        if mode == "Последние":
            st.selectbox("Показать данные за последние", list(RECENT), key="p_recent")
        else:
            step = timedelta(minutes=15)
            c = st.columns([1.15, 1])
            c[0].date_input("Начало", key="p_d1", min_value=first.date(),
                            max_value=last.date(), format="DD.MM.YYYY")
            c[1].time_input("Время начала", key="p_t1", step=step, label_visibility="hidden")
            c = st.columns([1.15, 1])
            c[0].date_input("Конец", key="p_d2", min_value=first.date(),
                            max_value=last.date(), format="DD.MM.YYYY")
            c[1].time_input("Время конца", key="p_t2", step=step, label_visibility="hidden")
        c = st.columns(2) if mode == "Интервал" else [st.container()]
        c[0].form_submit_button("Применить", type="primary", on_click=_fresh_data,
                                width="stretch")
        if mode == "Интервал":
            c[1].form_submit_button("Весь день", on_click=_whole_day, width="stretch",
                                    help="С 00:00 до 23:59 даты начала")
    if mode == "Интервал":
        st.caption(f"Данные собраны с {first:%d.%m.%Y %H:%M} по {last:%d.%m.%Y %H:%M}. "
                   f"Время можно ввести с клавиатуры.")

    period = current_period()
    counts = cached_counts(repo, period.key)
    if counts["stands"] + counts["mqtt"] == 0:
        st.warning(f"За период {period.text} данных нет. Данные собраны "
                   f"с {first:%d.%m.%Y %H:%M} по {last:%d.%m.%Y %H:%M}; когда именно шёл сбор — "
                   f"на странице «Архив данных».", icon="⚠️")
    else:
        st.caption(f"Сейчас показано: {period.text}. В периоде "
                   + plural(counts["stands"], "ответ стенда", "ответа стендов", "ответов стендов")
                   + ", " + plural(counts["mqtt"], "сообщение MQTT", "сообщения MQTT",
                                   "сообщений MQTT") + ".")
    st.button("Обновить данные сейчас", icon=":material/refresh:", on_click=_fresh_data,
              width="stretch", help="Сразу перечитать данные из БД: графики, аналитику и архив, "
                                    "не дожидаясь автообновления")
    return period


def sidebar_refresh():
    """Настройка автообновления — во всплывающем окне под периодом."""
    ss = st.session_state
    ss.setdefault("chart_refresh", "каждые 30 с")
    ss.setdefault("auto", True)
    label = (f"Автообновление графиков: {ss['chart_refresh']}" if ss["auto"]
             else "Автообновление выключено")
    with st.popover(label, icon=":material/schedule:"):
        st.toggle("Автообновление", key="auto",
                  help="Выключите, чтобы спокойно рассмотреть или сохранить график")
        st.selectbox("Как часто перерисовывать графики", list(CHART_REFRESH), key="chart_refresh")
        st.caption("Показатели, строка состояния и таблицы обновляются каждые 5 с. "
                   "Аналитика и архив пересчитываются кнопкой «Применить» или "
                   "«Обновить данные сейчас». Для интервала по датам графики не "
                   "перерисовываются — данные за прошлое не меняются.")


def fmt_int(n) -> str:
    """12345 -> '12 345'"""
    return f"{int(n):,}".replace(",", " ")


def fmt_num(value, digits=2, suffix="") -> str:
    if value is None or pd.isna(value):
        return "—"
    return f"{float(value):.{digits}f}{suffix}"


def pct_fraction(value) -> float:
    if value is None or pd.isna(value):
        return 0.0
    return min(max(float(value) / 100.0, 0.0), 1.0)


def status_ru(state) -> str:
    return STATUS_RU.get(state["channel_status"]) or state["channel_status_raw"] or "—"


def mode_ru(state) -> str:
    return MODE_RU.get(state["channel_mode"]) or state["channel_mode_raw"] or "—"


def chart(key: str, build, *args, height: int = 300, empty="Нет данных за выбранный период"):
    """
    Показывает график в блоке фиксированной высоты: при перерисовке страница
    не «прыгает». Ошибка одного графика не ломает страницу.
    """
    with st.container(height=height + 30, border=False):
        try:
            fig = build(*args)
        except Exception as exc:
            st.warning(f"График не построен: {exc}")
            return
        if fig is None:
            st.info(empty)
            return
        fig.update_layout(height=height, uirevision="keep")
        st.plotly_chart(fig, width="stretch", key=key,
                        config={"displaylogo": False, "showSendToCloud": False})


def table(df: pd.DataFrame, columns: dict, height: int = 300):
    """Таблица с русскими заголовками и фиксированной высотой."""
    if df.empty:
        with st.container(height=min(height, 80), border=False):
            st.info("Записей нет")
        return
    view = df[list(columns)].copy()
    for c in view.columns:
        if pd.api.types.is_datetime64_any_dtype(view[c]):
            view[c] = view[c].dt.strftime("%d.%m %H:%M:%S")
    st.dataframe(view.rename(columns=columns), hide_index=True, width="stretch", height=height)


def live(render, *args, charts: bool = False):
    """
    Выполняет render внутри фрагмента страницы, который обновляется сам:
    показатели — каждые REFRESH_SEC секунд, графики — с периодом из боковой панели.
    """
    # для интервала по датам (исторические данные) графики перерисовывать незачем
    fixed = charts and current_period().fixed

    def body():
        try:
            if charts and every is None and not fixed:
                st.button("Обновить графики", key=f"refresh_{render.__name__}_{args}")
            render(*args)
        except Exception as exc:
            st.error(f"Не удалось получить данные: {exc}. Проверьте, что MySQL запущен.")

    body.__name__ = body.__qualname__ = f"live_{render.__name__}"
    auto = st.session_state.get("auto", True)
    if charts:
        every = CHART_REFRESH.get(st.session_state.get("chart_refresh", "каждые 30 с"))
    else:
        every = REFRESH_SEC
    if not auto or fixed:
        every = None
    st.fragment(run_every=every)(body)()


def status_line(repo: dd.Repo, now: datetime):
    """
    Строка состояния постоянной высоты: зелёная — ошибок нет, красная — какой стенд
    в ошибке. Плюс всплывающее уведомление о каждом новом событии.
    """
    machines = repo.machines()
    problems = []
    for m in machines[machines["source_type"] == "json"].itertuples():
        s = repo.latest_state(int(m.id))
        if s is None or not int(s["has_error"]):
            continue
        if (pd.Timestamp(now) - s["ts"]).total_seconds() > 60:
            continue
        errs = repo.state_errors(int(s["id"]))
        desc = ", ".join(
            f"№{e.error_number}" + (f" ({e.error_text})" if e.error_text else "")
            for e in errs.itertuples()) or "без описания"
        problems.append(f"{m.code}: {desc}")
    with st.container(height=78, border=False):
        if problems:
            st.error("Ошибка сейчас — " + "; ".join(problems), icon="🚨")
        else:
            st.success(f"Сейчас ошибок на стендах нет · обновлено в {now:%H:%M:%S}", icon="✅")

    key = "last_event_id"
    if key not in st.session_state:
        st.session_state[key] = repo.max_event_id()
        return
    new = repo.events_after(st.session_state[key])
    if new.empty:
        return
    st.session_state[key] = int(new["id"].max())
    important = new[new["event_type"].isin(["error", "offline", "no_connection"])].tail(3)
    for e in important.itertuples():
        try:
            st.toast(f"{e.code}: {e.event_ru}. {str(e.details)[:120]}", icon="🚨")
        except Exception:
            pass


def link_line(link: dict):
    st.markdown(f":{link['color']}[● **{link['label']}**] {link['detail']}")


def chart_caption(period: "Period"):
    if period.fixed:
        st.caption(f"Графики {period.text} (исторические данные)")
    else:
        st.caption(f"Графики {period.text}, обновлены в {datetime.now():%H:%M:%S}")


def status_help():
    """Пояснения: что означает каждый статус и режим канала."""
    with st.expander("Что означают статусы и режимы канала"):
        cols = ["Название на дашборде", "Как пишет стенд", "Что означает"]
        st.markdown("**Статусы канала**")
        st.dataframe(pd.DataFrame(dd.STATUS_HELP, columns=cols), hide_index=True,
                     width="stretch", height=38 + 35 * len(dd.STATUS_HELP))
        st.markdown("**Режимы канала**")
        st.dataframe(pd.DataFrame(dd.MODE_HELP, columns=cols), hide_index=True,
                     width="stretch", height=38 + 35 * len(dd.MODE_HELP))


# ---------------------------------------------------------------------------
# Страница «Обзор» (графиков нет — только показатели)
# ---------------------------------------------------------------------------
def stand_card(repo: dd.Repo, m, now: datetime):
    st.markdown(f"#### {m.name}")
    link_line(repo.link_status(int(m.id), now, POLL_SEC, OFFLINE_SEC))
    s = repo.latest_state(int(m.id))
    if s is None:
        st.info("Данных пока нет")
        return
    a, b = st.columns(2)
    a.metric("Статус канала", status_ru(s))
    b.metric("Режим канала", mode_ru(s))
    st.progress(pct_fraction(s["program_percent"]),
                text=f"Выполнение программы: {fmt_num(s['program_percent'], 0, ' %')}")
    st.caption(f"Программа: {s['program']}  \n"
               f"Время работы программы {dd.fmt_hms(s['program_time_s'])} · "
               f"последний опрос {s['ts']:%H:%M:%S}")


def demo_card(ov: pd.DataFrame, now: datetime):
    st.markdown("#### Демо ЧПУ токарного станка (MQTT)")
    o = ov.set_index("topic")
    demo_rows = o.loc[o.index.intersection(list(DEMO.values()))]
    last = demo_rows["last_ts"].max() if not demo_rows.empty else pd.NaT
    if pd.isna(last):
        link_line({"color": "gray", "label": "Нет данных", "detail": ""})
    elif (pd.Timestamp(now) - last).total_seconds() > 60:
        link_line({"color": "orange", "label": "Нет свежих данных",
                   "detail": f"последнее сообщение в {last:%H:%M:%S}"})
    else:
        link_line({"color": "green", "label": "Данные поступают",
                   "detail": f"последнее сообщение в {last:%H:%M:%S}"})

    def val(topic):
        return o.loc[topic, "value"] if topic in o.index else None

    program = o.loc[DEMO["program"], "payload"] if DEMO["program"] in o.index else None
    a, b = st.columns(2)
    a.metric("X, мм", fmt_num(val(DEMO["x"]), 3))
    b.metric("Z, мм", fmt_num(val(DEMO["z"]), 3))
    st.progress(pct_fraction(val(DEMO["percent"])),
                text=f"Выполнение программы: {fmt_num(val(DEMO['percent']), 0, ' %')}")
    st.caption(f"Программа: {program if isinstance(program, str) else '—'}")
    c, d = st.columns(2)
    c.metric("Температура, °C", fmt_num(val(DEMO["temp"]), 1))
    d.metric("Влажность, %", fmt_num(val(DEMO["hum"]), 1))


def totals_block(t: dict):
    a, b = st.columns(2)
    a.metric("MQTT-сообщений", f"{int(t['mqtt'] or 0):,}".replace(",", " "))
    b.metric("Опросов стендов", f"{int(t['polls'] or 0):,}".replace(",", " "),
             help=f"Из них без ответа (нет связи): {int(t['polls_failed'] or 0)}")
    c, d = st.columns(2)
    c.metric("Состояний ЧПУ", f"{int(t['states'] or 0):,}".replace(",", " "))
    d.metric("Событий", int(t["events"] or 0))
    if pd.notna(t.get("first_ts")) and pd.notna(t.get("last_ts")):
        dur = (t["last_ts"] - t["first_ts"]).total_seconds()
        st.caption(f"Сбор данных с {t['first_ts']:%d.%m %H:%M}, накоплено "
                   f"{int(dur // 3600)} ч {int(dur % 3600 // 60)} мин")


def render_overview():
    repo, now = get_repo(), datetime.now()
    status_line(repo, now)
    machines = repo.machines()
    ov = repo.topic_overview()
    # Три карточки: фиксированная высота и минимальная ширина ряда — при узком окне
    # карточки не сжимаются, а страница прокручивается по горизонтали
    with st.container(key="overview_cards"):
        cols = st.columns(3)
        for col, m in zip(cols, machines[machines["source_type"] == "json"].itertuples()):
            with col.container(border=True, height=500):
                stand_card(repo, m, now)
        with cols[2].container(border=True, height=500):
            demo_card(ov, now)

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Последние значения MQTT")
        table(ov, {"topic": "Топик", "payload": "Последнее значение", "last_ts": "Время",
                   "n": "Сообщений", "description": "Описание"}, height=460)
    with right:
        st.subheader("Сбор данных")
        totals_block(cached_totals(repo))

    st.subheader("Последние события")
    table(repo.events(ALL_TIME, limit=10),
          {"ts": "Время", "code": "Стенд", "event_ru": "Событие", "details": "Подробности"},
          height=390)


def page_overview():
    st.title("Мониторинг стендов ЧПУ")
    live(render_overview)


# ---------------------------------------------------------------------------
# Страницы стендов id3 и id5
# ---------------------------------------------------------------------------
def render_stand_top(machine_id: int):
    """Показатели стенда — обновляются каждые 5 секунд."""
    repo, now = get_repo(), datetime.now()
    status_line(repo, now)
    link_line(repo.link_status(machine_id, now, POLL_SEC, OFFLINE_SEC))
    s = repo.latest_state(machine_id)
    if s is None:
        st.info("Данных по стенду пока нет — проверьте, что сборщик запущен.")
        return

    with st.container(key="stand_state"):
        r1 = st.columns(4, border=True)
    r1[0].metric("Статус канала", status_ru(s),
                 help=f"Как пишет стенд: {s['channel_status_raw'] or '—'}. "
                      "Пояснения ко всем статусам — внизу страницы.")
    r1[1].metric("Режим канала", mode_ru(s),
                 help=f"Как пишет стенд: {s['channel_mode_raw'] or '—'}")
    r1[2].metric("Программа", dd.basename(s["program"]), help=str(s["program"]))
    r1[3].metric("Процент выполнения программы", fmt_num(s["program_percent"], 0, " %"))
    st.progress(pct_fraction(s["program_percent"]),
                text=f"Программа {s['program']}: {fmt_num(s['program_percent'], 0, ' %')}")
    r2 = st.columns(4, border=True)
    r2[0].metric("Время работы ядра (текущее)", dd.fmt_hms(s["core_time_current_s"]))
    r2[1].metric("Время работы ядра (всего)", dd.fmt_hms(s["core_time_total_s"]))
    r2[2].metric("Время работы канала (всего)", dd.fmt_hms(s["channel_time_total_s"]))
    r2[3].metric("Время работы программы", dd.fmt_hms(s["program_time_s"]))
    st.caption(f"Перезапусков ядра: {s['core_restarts']} · каналов: {s['channels_count']} · "
               f"последний опрос {s['ts']:%H:%M:%S}")

    # Текущая ошибка — блок постоянной высоты, чтобы ниже ничего не сдвигалось
    with st.container(height=140, border=True):
        if int(s["has_error"]):
            st.markdown("**Текущая ошибка (раздел «Ошибка» в ответе стенда)**")
            table(repo.state_errors(int(s["id"])),
                  {"error_number": "Номер ошибки", "channel": "Канал", "error_text": "Текст",
                   "description": "Описание", "action": "Что сделать",
                   "error_time_cnc": "Время (по ЧПУ)"}, height=75)
        else:
            st.markdown("**Текущая ошибка:** нет")

    st.markdown("**Положение осей (последний опрос)**")
    axes = repo.state_axes(int(s["id"]))
    if axes.empty:
        st.info("Нет данных по осям")
    else:
        pivot = axes.pivot_table(index="channel", columns="axis",
                                 values="position_mm", aggfunc="first")
        pivot = pivot[[a for a in dd.AXIS_ORDER if a in pivot.columns]
                      + [a for a in pivot.columns if a not in dd.AXIS_ORDER]]
        pivot.index = [f"Канал {i}" for i in pivot.index]
        st.dataframe(pivot.round(3), width="stretch", height=38 + 35 * len(pivot))
        st.caption(ROTARY_NOTE)


def render_stand_charts(machine_id: int):
    """Графики стенда — обновляются реже (период выбирается в боковой панели)."""
    repo, period = get_repo(), current_period()
    since, until, now = period.since, period.until, period.end
    chart_caption(period)
    states = repo.states(machine_id, since, until)
    st_iv = dd.intervals(states, "channel_status", POLL_SEC, now=now)
    md_iv = dd.intervals(states, "channel_mode", POLL_SEC, now=now)

    st.markdown("**Статус и режим канала во времени**")
    chart(f"timeline_{machine_id}", dc.status_timeline, st_iv, md_iv, STATUS_RU, MODE_RU,
          height=230)

    c1, c2 = st.columns([1, 2])
    with c1:
        st.markdown("**Доля времени по статусам за период**")
        chart(f"pie_{machine_id}", dc.status_pie, st_iv, STATUS_RU)
    with c2:
        st.markdown("**Процент выполнения программы**")
        chart(f"pct_{machine_id}", dc.percent_line, states)

    axes_ser = repo.axes_series(machine_id, since, until=until)
    linear = axes_ser[axes_ser["axis"].isin(dd.LINEAR_AXES)]
    rotary = axes_ser[~axes_ser["axis"].isin(dd.LINEAR_AXES)]
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Линейные оси X, Y, Z канала 1, мм**")
        chart(f"axes_lin_{machine_id}", dc.lines, dd.downsample(linear, by="axis"),
              "position_mm", "axis", "мм")
    with c2:
        st.markdown("**Поворотные оси и шпиндели канала 1 (B, C, S, S2)**")
        chart(f"axes_rot_{machine_id}", dc.lines, dd.downsample(rotary, by="axis"),
              "position_mm", "axis", "угловое положение")

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Положение линейных осей на конец интервала, мм**" if period.fixed
                    else "**Текущее положение линейных осей, мм**")
        latest = repo.latest_state(machine_id, until)
        axes = repo.state_axes(int(latest["id"])) if latest is not None else pd.DataFrame(
            columns=["channel", "axis", "position_mm"])
        chart(f"axes_bar_{machine_id}", dc.axes_bar, axes)
    with c2:
        topics = repo.topics()
        own = topics[topics["machine_id"] == machine_id]
        st.markdown("**Датчики у стенда: температура и влажность**")
        ser = repo.mqtt_series(list(own["topic"]), since, until)
        if ser.empty:
            with st.container(height=330, border=False):
                st.info(f"Датчики у стенда ({', '.join(own['topic'])}) за выбранный период "
                        f"данных не передавали.")
        else:
            ser = ser.merge(own[["topic", "description"]], on="topic")
            chart(f"sensors_{machine_id}", dc.lines, dd.downsample(ser, by="description"),
                  "value", "description", "°C / %")

    ev = repo.events(since, [machine_id], ["error"], limit=200, until=until)
    st.markdown(f"**Ошибки за период: {len(ev)}**")
    table(ev, {"ts": "Время", "details": "Подробности"}, height=250)


def page_id3():
    st.title("Стенд набора тестовых программ (id3)")
    live(render_stand_top, 3)
    live(render_stand_charts, 3, charts=True)
    status_help()


def page_id5():
    st.title("Стенд гравировального станка (id5)")
    live(render_stand_top, 5)
    live(render_stand_charts, 5, charts=True)
    status_help()


# ---------------------------------------------------------------------------
# Страница «Демо ЧПУ (MQTT)»
# ---------------------------------------------------------------------------
def render_demo_top():
    repo, now = get_repo(), datetime.now()
    status_line(repo, now)
    o = repo.topic_overview().set_index("topic")

    def val(topic):
        return o.loc[topic, "value"] if topic in o.index else None

    program = o.loc[DEMO["program"], "payload"] if DEMO["program"] in o.index else None
    r = st.columns(4, border=True)
    r[0].metric("X, мм", fmt_num(val(DEMO["x"]), 3))
    r[1].metric("Z, мм", fmt_num(val(DEMO["z"]), 3))
    r[2].metric("Температура, °C", fmt_num(val(DEMO["temp"]), 1))
    r[3].metric("Влажность, %", fmt_num(val(DEMO["hum"]), 1))
    st.markdown(f"**Программа:** `{program if isinstance(program, str) else '—'}`")
    st.progress(pct_fraction(val(DEMO["percent"])),
                text=f"Выполнение программы: {fmt_num(val(DEMO['percent']), 0, ' %')}")


def render_demo_charts():
    repo, period = get_repo(), current_period()
    since, until = period.since, period.until
    chart_caption(period)
    ser = repo.mqtt_series([DEMO["x"], DEMO["z"], DEMO["percent"], DEMO["temp"], DEMO["hum"]],
                           since, until)
    names = {DEMO["x"]: "X", DEMO["z"]: "Z", DEMO["percent"]: "Выполнение, %",
             DEMO["temp"]: "Температура, °C", DEMO["hum"]: "Влажность, %"}
    ser["name"] = ser["topic"].map(names)

    st.markdown("**Траектория инструмента в плоскости Z–X (последние 2000 точек)**")
    chart("demo_traj", dc.trajectory, dd.trajectory(ser, DEMO["x"], DEMO["z"]), height=340)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Координата X во времени, мм**")
        chart("demo_x", dc.lines, dd.downsample(ser[ser["topic"] == DEMO["x"]], by="name"),
              "value", "name", "мм")
    with c2:
        st.markdown("**Координата Z во времени, мм**")
        chart("demo_z", dc.lines, dd.downsample(ser[ser["topic"] == DEMO["z"]], by="name"),
              "value", "name", "мм")
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Процент выполнения программы**")
        chart("demo_pct", dc.lines, dd.downsample(ser[ser["topic"] == DEMO["percent"]], by="name"),
              "value", "name", "%", 300, "hv")
    with c2:
        st.markdown("**Температура и влажность**")
        chart("demo_th", dc.lines,
              dd.downsample(ser[ser["topic"].isin([DEMO["temp"], DEMO["hum"]])], by="name"),
              "value", "name", "°C / %")

    st.markdown("**Смены программы за период**")
    prog = repo.mqtt_series([DEMO["program"]], since, until)
    prog = prog[prog["payload"] != prog["payload"].shift()]
    table(prog.sort_values("ts", ascending=False).head(15),
          {"ts": "Время", "payload": "Программа"}, height=250)


def page_demo():
    st.title("Демо ЧПУ токарного станка (MQTT)")
    live(render_demo_top)
    live(render_demo_charts, charts=True)


# ---------------------------------------------------------------------------
# Страница «Датчики»
# ---------------------------------------------------------------------------
def render_sensors_top():
    repo, now = get_repo(), datetime.now()
    status_line(repo, now)
    o = repo.topic_overview().set_index("topic")

    def val(topic):
        return o.loc[topic, "value"] if topic in o.index else None

    r = st.columns(4, border=True)
    r[0].metric("Демо: температура, °C", fmt_num(val("demodata/temp"), 1))
    r[1].metric("Демо: влажность, %", fmt_num(val("demodata/hump"), 1))
    r[2].metric("Демо ЧПУ: температура, °C", fmt_num(val(DEMO["temp"]), 1))
    r[3].metric("Демо ЧПУ: влажность, %", fmt_num(val(DEMO["hum"]), 1))


def render_sensors_charts():
    repo, period = get_repo(), current_period()
    since, until = period.since, period.until
    chart_caption(period)
    ov = repo.topic_overview()

    st.subheader("Демо-датчики (demodata)")
    ser = repo.mqtt_series(DEMO_SENSORS, since, until)
    ser = ser.merge(ov[["topic", "description"]], on="topic")
    chart("demo_sensors", dc.lines, dd.downsample(ser, by="description"),
          "value", "description", "°C / %")

    st.subheader("Датчики у стендов (sensor/*)")
    stand = ov[ov["topic"].str.startswith("sensor/")]
    ser2 = repo.mqtt_series(list(stand["topic"]), since, until)
    if ser2.empty:
        st.info("Датчики у стендов (sensor/t3, h3, t5, h5) за выбранный период данных "
                "не передавали. Для анализа используются демо-датчики.")
    else:
        ser2 = ser2.merge(ov[["topic", "description"]], on="topic")
        chart("stand_sensors", dc.lines, dd.downsample(ser2, by="description"),
              "value", "description", "°C / %")

    st.subheader("Все MQTT-топики")
    table(ov, {"topic": "Топик", "description": "Описание", "unit": "Ед.",
               "n": "Сообщений", "payload": "Последнее значение", "last_ts": "Время"},
          height=460)


def page_sensors():
    st.title("Датчики температуры и влажности")
    live(render_sensors_top)
    live(render_sensors_charts, charts=True)


# ---------------------------------------------------------------------------
# Страница «События»
# ---------------------------------------------------------------------------
def render_events_top():
    status_line(get_repo(), datetime.now())


def render_events(machine_ids, types):
    repo, period = get_repo(), current_period()
    chart_caption(period)
    ev = repo.events(period.since, machine_ids, types, limit=2000, until=period.until)
    st.markdown(f"**Событий за период: {len(ev)}** "
                f"(уведомление отправлено: {int(ev['notified'].fillna(0).astype(int).sum())})")
    c1, c2 = st.columns(2)
    with c1:
        chart("events_bar", dc.events_bar, ev, height=280)
    with c2:
        if not ev.empty:
            cnt = (ev.pivot_table(index="event_ru", columns="code", values="id",
                                  aggfunc="count", fill_value=0)
                   .rename_axis(index="Событие", columns=None).reset_index())
            st.markdown("**Количество по стендам**")
            st.dataframe(cnt, hide_index=True, width="stretch", height=38 + 35 * len(cnt))
    table(ev, {"ts": "Время", "code": "Стенд", "event_ru": "Событие",
               "details": "Подробности"}, height=420)


def page_events():
    st.title("Журнал событий")
    live(render_events_top)
    machines = get_repo().machines()
    json_m = machines[machines["source_type"] == "json"]
    codes = dict(zip(json_m["code"], json_m["id"]))
    c1, c2 = st.columns(2)
    sel_codes = c1.multiselect("Стенды", list(codes), default=list(codes))
    sel_types = c2.multiselect("Типы событий", list(dd.EVENT_RU.values()),
                               default=list(dd.EVENT_RU.values()))
    ru_to_code = {v: k for k, v in dd.EVENT_RU.items()}
    ids = [int(codes[c]) for c in sel_codes]
    types = [ru_to_code[t] for t in sel_types]
    if not ids or not types:
        st.info("Выберите хотя бы один стенд и один тип событий")
        return
    live(render_events, ids, types, charts=True)


# ---------------------------------------------------------------------------
# Страница «Аналитика»
# ---------------------------------------------------------------------------
AN_THRESHOLDS = {"60 с": 60, "30 с": 30}
AN_PRECISION = {"точное совпадение": "eq_exact", "с округлением до 0,1": "eq_01",
                "с округлением до целых": "eq_int"}
AN_SECTIONS = ["Итоги", "Статусы", "Программы", "Режимы", "Online / offline", "Ошибки",
               "Программы демо ЧПУ", "Температура и влажность", "Длительность программ",
               "Датчики", "Схема базы данных"]
ONOFF_COLORS = {"Online": "#2E9E5B", "Offline": "#E0A030"}
ONOFF_PIE_COLORS = {"online": "#2E9E5B", "offline": "#E0A030", "nodata": "#B4B2A9"}
METHOD_TEXT = """
**Как считается аналитика**

1) Все доли считаются **по времени**, а не по количеству записей. Каждый опрос стенда
«действует» до следующего опроса (обычно 5 с).
2) Если следующего опроса не было дольше 20 с (нет связи со стендом или сборщик не работал),
это время **не приписывается ни одному статусу** и показывается отдельно как «нет данных».
3) **Online / offline:** стенд offline, если «Время работы ядра (текущее)» не меняется
дольше порога (по умолчанию 60 с).
4) **Ошибка:** одно возникновение — это переход стенда в ошибку (статус «Ошибка» или
раздел «Ошибка_N» в JSON). К нему подбираются ближайшие по времени температура и влажность
и программа, которая была загружена.
5) **Программы демо ЧПУ:** программа из топика cnc/lathe/program действует до следующего
сообщения о программе; время считается по частым сообщениям о проценте выполнения.
Прогон программы — от сброса процента до следующего сброса или смены программы;
полный прогон — от ≤ 10 % до ≥ 90 %.
6) **Температура и влажность:** показания сопоставляются по ближайшему времени
(расхождение не более 5 с) и сравниваются точно или с округлением.
"""


def plural(n: int, one: str, few: str, many: str) -> str:
    """Согласование числительного: 1 раз, 2 раза, 5 раз."""
    n = abs(int(n))
    if n % 10 == 1 and n % 100 != 11:
        word = one
    elif 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        word = few
    else:
        word = many
    return f"{fmt_int(n)} {word}"


def fmt_dt(ts) -> str:
    return "—" if ts is None or pd.isna(ts) else f"{ts:%d.%m.%Y %H:%M:%S}"


@st.cache_data(ttl=300, show_spinner="Считаю аналитику по накопленным данным…")
def analytics_bundle(_repo, pkey: tuple, period_text: str, threshold_s: int, nonce: int) -> dict:
    """Все расчёты аналитики за выбранный период (кэшируются на 5 минут)."""
    now = datetime.now()
    since, until = period_bounds(pkey)
    machines, topics = _repo.machines(), _repo.topics()

    stands = {}
    for m in machines[machines["source_type"] == "json"].itertuples():
        mid = int(m.id)
        own = topics[topics["machine_id"] == mid]
        sens = _repo.mqtt_series(list(own["topic"]), since, until)
        used, source = own, f"датчики у стенда ({', '.join(own['topic'])})"
        if sens["value"].dropna().empty:
            used = topics[topics["topic"].isin(DEMO_SENSORS)]
            sens = _repo.mqtt_series(DEMO_SENSORS, since, until)
            source = ("демо-датчики demodata/temp и demodata/hump — датчики у стенда "
                      "за период данных не передавали")
        sens = sens.merge(used[["topic", "quantity"]], on="topic")
        a = an.stand_analysis(_repo.states(mid, since, until),
                              _repo.errors_since(mid, since, until), sens,
                              threshold_s, POLL_SEC, STATUS_RU, MODE_RU)
        a.update(code=m.code, name=m.name, sensor_source=source,
                 polls=_repo.poll_counts(mid, since, until))
        stands[mid] = a

    ser = _repo.mqtt_series([DEMO["percent"], DEMO["program"], DEMO["temp"], DEMO["hum"]],
                            since, until)
    grid = ser[ser["topic"] == DEMO["percent"]]
    steps = grid["ts"].diff().dt.total_seconds().dropna()
    step = float(steps.median()) if not steps.empty else 1.0
    gap = max(an.MAX_GAP_SEC, 5 * step)
    frame = an.demo_program_frame(grid, ser[ser["topic"] == DEMO["program"]])
    dur = an.sample_durations(frame["ts"], step, gap) if not frame.empty else pd.Series(dtype=float)
    runs = an.demo_runs(frame, step, gap)
    demo = {"coverage": an.coverage(frame["ts"], dur),
            "programs": an.shares(frame["program"], dur) if not frame.empty else pd.DataFrame(),
            "runs": runs, "summary": an.demo_program_summary(runs), "step": step}

    pairs = an.temp_hum_pairs(ser[ser["topic"] == DEMO["temp"]], ser[ser["topic"] == DEMO["hum"]])
    sensor_topics = [t for t in topics["topic"]
                     if t not in (DEMO["x"], DEMO["z"], DEMO["program"], DEMO["percent"])]
    names = dict(zip(topics["topic"], topics["description"]))
    stats = an.sensor_stats(_repo.mqtt_series(sensor_topics, since, until), names)
    return {"computed_at": now, "since": since, "until": until, "period": period_text,
            "threshold": threshold_s, "stands": stands, "demo": demo,
            "pairs": pairs, "stats": stats}


# --- тексты выводов ---
def concl_share(a, key, noun) -> str:
    if a["empty"] or a[key].empty:
        return "Нет данных за период."
    top = a[key].iloc[0]
    return (f"Больше всего времени стенд {a['code']} находился в {noun} «{top['name']}» — "
            f"{top['share']:.1f} % наблюдаемого времени ({top['time']}).")


def concl_programs(a) -> str:
    p = a["programs"] if not a["empty"] else pd.DataFrame()
    if p.empty:
        return "Нет данных за период."
    if p["run_s"].sum() > 0:
        top = p.iloc[0]
        text = (f"Больше всего выполнялась программа {top['name']}: {top['run_share']:.1f} % "
                f"времени в статусе «Работа» ({top['run_time']}), запусков — {top['launches']}.")
    else:
        top = p.sort_values("loaded_s", ascending=False).iloc[0]
        text = (f"Статус «Работа» за период не встречался. Дольше всего была загружена "
                f"программа {top['name']}: {top['loaded_share']:.1f} % времени ({top['loaded_time']}).")
    most = p.sort_values("launches", ascending=False).iloc[0]
    if most["launches"] > 0 and most["program"] != top["program"]:
        text += f" Чаще всего запускалась {most['name']} ({plural(most['launches'], 'раз', 'раза', 'раз')})."
    return text


def concl_onoff(a, threshold) -> str:
    if a["empty"]:
        return "Нет данных за период."
    span, nd = a["coverage"]["span_s"], a["coverage"]["nodata_s"]
    on, off = a["online_s"], a["offline_s"]
    return (f"За {dd.fmt_hms(span)} наблюдения стенд {a['code']} был online {dd.fmt_hms(on)} "
            f"({an.pct(on, span):.1f} %), offline {dd.fmt_hms(off)} ({an.pct(off, span):.1f} %), "
            f"нет данных {dd.fmt_hms(nd)} ({an.pct(nd, span):.1f} %). Эпизодов offline "
            f"(ядро не менялось {threshold} с и дольше): {len(a['offline_episodes'])}.")


def concl_errors(a) -> str:
    if a["empty"]:
        return "Нет данных за период."
    occ = a["errors"]
    if occ.empty:
        return f"Ошибок на стенде {a['code']} за период не зафиксировано."
    top = a["errors_by_number"].iloc[0]
    text = f" ({top['text']})" if isinstance(top["text"], str) and top["text"] else ""
    progs = occ["program"].map(dd.basename).value_counts()
    return (f"Зафиксировано {plural(len(occ), 'возникновение', 'возникновения', 'возникновений')} "
            f"ошибок, суммарно в ошибке "
            f"{dd.fmt_hms(a['error_time_s'])} ({an.pct(a['error_time_s'], a['coverage']['observed_s']):.1f} % "
            f"наблюдаемого времени). Чаще всего — ошибка №{top['numbers']}{text}: "
            f"{plural(top['count'], 'раз', 'раза', 'раз')}. Чаще всего ошибки возникали при программе "
            f"{progs.index[0]} ({plural(progs.iloc[0], 'раз', 'раза', 'раз')}). "
            f"Последняя ошибка — {fmt_dt(occ.iloc[0]['start'])}.")


def concl_demo_programs(demo) -> str:
    p = demo["programs"]
    if p.empty:
        return "Нет данных о программах демо ЧПУ за период."
    top = p.iloc[0]
    return (f"Больше всего времени выполнялась программа {top['name']} — {top['share']:.1f} % "
            f"({top['time']}). Всего программ за период: {len(p)}.")


def concl_th(pairs) -> str:
    if pairs.empty:
        return "Нет данных о температуре и влажности демо ЧПУ за период."
    return (f"Сопоставлено {plural(len(pairs), 'пара', 'пары', 'пар')} показаний (ближайшие по времени, расхождение не более 5 с). "
            f"Точных совпадений температуры и влажности: {int(pairs['eq_exact'].sum())}, "
            f"с округлением до 0,1: {int(pairs['eq_01'].sum())}, до целых: {int(pairs['eq_int'].sum())}.")


def concl_longest(demo) -> str:
    s = demo["summary"]
    if s.empty:
        return "Нет данных о прогонах программ за период."
    comp = s[s["complete"] > 0]
    if not comp.empty:
        top = comp.sort_values("complete_mean_s", ascending=False).iloc[0]
        return (f"Самая продолжительная программа — {top['program']}: средняя длительность полного "
                f"прогона {top['complete_mean']} (полных прогонов: {top['complete']}, "
                f"самый долгий {top['complete_max']}).")
    est = s.dropna(subset=["est_mean_s"])
    if est.empty:
        return "Полных прогонов за период не зафиксировано, оценить длительность не удалось."
    top = est.sort_values("est_mean_s", ascending=False).iloc[0]
    return (f"Полных прогонов (от 0 до 100 %) за период не зафиксировано. По скорости роста процента "
            f"выполнения самая продолжительная программа — {top['program']}: около {top['est_mean']} "
            f"на полный цикл.")


def conclusion(text: str):
    st.markdown(f"**Вывод.** {text}")


def download(df: pd.DataFrame, name: str, key: str):
    if not df.empty:
        st.download_button("Скачать таблицу (CSV)", df.to_csv(index=False).encode("utf-8-sig"),
                           file_name=name, mime="text/csv", key=key)


# --- разделы ---
def onoff_shares(a) -> pd.DataFrame:
    rows = [("online", "Online", a["online_s"]), ("offline", "Offline", a["offline_s"]),
            ("nodata", "Нет данных", a["coverage"]["nodata_s"])]
    df = pd.DataFrame(rows, columns=["code", "name", "seconds"])
    df = df[df["seconds"] > 0].reset_index(drop=True)
    df["time"] = df["seconds"].map(dd.fmt_hms)
    return df


def program_bar_frame(p: pd.DataFrame, top: int = 5):
    """Топ программ для диаграммы: доля времени работы, а если «Работы» не было — загрузки."""
    value = "run_share" if p["run_s"].sum() > 0 else "loaded_share"
    d = p.sort_values(value, ascending=False).head(top).copy()
    d["label"] = d[value].map(lambda v: f"{v:.1f} %")
    return d, value


def summary_row(num: int, title: str, b, cell):
    """Одна тема итогов: id3 и id5 рядом, в каждой колонке диаграмма и вывод."""
    st.subheader(f"{num}. {title}")
    stands = list(b["stands"].values())
    for col, a in zip(st.columns(len(stands), border=True), stands):
        with col:
            st.markdown(f"**Стенд {a['code']}**")
            if a["empty"]:
                st.info("Нет данных за период")
            else:
                cell(a)


def cell_status(a):
    chart(f"sum_status_{a['code']}", dc.share_pie, a["status"], dd.STATUS_COLORS, height=260)
    st.markdown(concl_share(a, "status", "статусе"))


def cell_mode(a):
    chart(f"sum_mode_{a['code']}", dc.share_pie, a["mode"], dd.MODE_COLORS, height=260)
    st.markdown(concl_share(a, "mode", "режиме"))


def cell_programs(a):
    p = a["programs"]
    if not p.empty:
        d, value = program_bar_frame(p)
        chart(f"sum_prog_{a['code']}", dc.share_bar, d, "name", value, "label", "%",
              height=max(200, 60 + 34 * len(d)))
    st.markdown(concl_programs(a))


def cell_onoff(a, threshold):
    chart(f"sum_onoff_{a['code']}", dc.share_pie, onoff_shares(a), ONOFF_PIE_COLORS, height=260)
    st.markdown(concl_onoff(a, threshold))


def cell_errors(a):
    occ = a["errors"]
    m = st.columns(2)
    m[0].metric("Возникновений ошибок", len(occ))
    m[1].metric("Время в ошибке", dd.fmt_hms(a["error_time_s"]))
    if not occ.empty:
        chart(f"sum_err_{a['code']}", dc.count_bar, a["errors_by_number"].head(5), "numbers",
              "count", "count", "Номер ошибки", "Количество", height=240)
    st.markdown(concl_errors(a))


def section_summary(b):
    cols = st.columns(len(b["stands"]) + 1, border=True)
    for col, a in zip(cols, b["stands"].values()):
        cov = a.get("coverage", {})
        col.metric(f"Наблюдение стенда {a['code']}", dd.fmt_hms(cov.get("observed_s", 0)),
                   help=f"Опросов: {a['polls']['ok']} успешных, {a['polls']['fail']} без ответа")
    cols[-1].metric("Наблюдение демо ЧПУ", dd.fmt_hms(b["demo"]["coverage"]["observed_s"]))

    summary_row(1, "Статус канала: в каком статусе стенд был дольше всего", b, cell_status)
    summary_row(2, "Программы: какая выполнялась больше всего", b, cell_programs)
    summary_row(3, "Режим канала: в каком режиме стенд был дольше всего", b, cell_mode)
    summary_row(4, "Online и offline", b, lambda a: cell_onoff(a, b["threshold"]))
    summary_row(5, "Ошибки: когда возникали и при каких условиях", b, cell_errors)

    demo = b["demo"]
    st.subheader("6. Демо ЧПУ: какая программа выполнялась больше всего")
    with st.container(border=True):
        p = demo["programs"]
        if not p.empty:
            d = p.head(8).copy()
            d["label"] = d["share"].map(lambda v: f"{v:.1f} %")
            chart("sum_demo_prog", dc.share_bar, d, "name", "share", "label", "% времени",
                  height=max(200, 60 + 34 * len(d)))
        st.markdown(concl_demo_programs(demo))

    st.subheader("7. Демо ЧПУ: когда температура равна влажности")
    with st.container(border=True):
        pairs = b["pairs"]
        if not pairs.empty:
            m = st.columns(3)
            m[0].metric("Точных совпадений", int(pairs["eq_exact"].sum()))
            m[1].metric("С округлением до 0,1", int(pairs["eq_01"].sum()))
            m[2].metric("С округлением до целых", int(pairs["eq_int"].sum()))
        st.markdown(concl_th(pairs) + " Список моментов — в разделе «Температура и влажность».")

    st.subheader("8. Демо ЧПУ: самая продолжительная программа")
    with st.container(border=True):
        s = demo["summary"]
        if not s.empty:
            d = s.copy()
            d["minutes"] = d["complete_mean_s"].fillna(d["est_mean_s"]) / 60
            d = d.dropna(subset=["minutes"]).sort_values("minutes", ascending=False).head(8)
            if not d.empty:
                d["label"] = [f"{m:.1f} мин" + ("" if pd.notna(c) else " (оценка)")
                              for m, c in zip(d["minutes"], d["complete_mean_s"])]
                chart("sum_longest", dc.share_bar, d, "program", "minutes", "label",
                      "минут на прогон", height=max(200, 60 + 34 * len(d)))
        st.markdown(concl_longest(demo))

    rows = []
    for a in b["stands"].values():
        rows += [(1, "Статус канала", a["code"], concl_share(a, "status", "статусе")),
                 (2, "Программы", a["code"], concl_programs(a)),
                 (3, "Режим канала", a["code"], concl_share(a, "mode", "режиме")),
                 (4, "Online и offline", a["code"], concl_onoff(a, b["threshold"])),
                 (5, "Ошибки", a["code"], concl_errors(a))]
    rows += [(6, "Программы", "демо ЧПУ", concl_demo_programs(demo)),
             (7, "Температура = влажность", "демо ЧПУ", concl_th(b["pairs"])),
             (8, "Самая продолжительная программа", "демо ЧПУ", concl_longest(demo))]
    download(pd.DataFrame(rows, columns=["№", "Тема", "Объект", "Вывод"]),
             "analytics_summary.csv", "dl_summary")
    with st.expander("Как считается аналитика"):
        st.markdown(METHOD_TEXT)


def section_erd():
    st.markdown("**Схема базы данных (ERD), построена в MySQL Workbench по рабочей базе**")
    show_svg(ASSETS / "erd.svg", 900)
    st.caption("Справочники: machine (оборудование), topic_map (MQTT-топики). Сырые данные: "
               "mqtt_message, raw_json. Разобранные данные стендов: cnc_state, cnc_axis, cnc_error. "
               "Журнал событий: event. opcua_value — резерв для подключения OPC UA. Все записи хранятся с меткой времени.")


def per_stand(b):
    stands = list(b["stands"].values())
    return zip(st.columns(len(stands)), stands) if stands else []


def section_shares(b, key, noun, colors, title):
    for col, a in per_stand(b):
        with col:
            st.subheader(f"{a['code']}: {title}")
            if a["empty"]:
                st.info("Нет данных за период")
                continue
            chart(f"an_{key}_pie_{a['code']}", dc.share_pie, a[key], colors)
            table(a[key], {"name": "Значение", "time": "Время", "share": "Доля, %"},
                  height=38 + 35 * min(len(a[key]), 8))
            conclusion(concl_share(a, key, noun))


def section_programs(b):
    for col, a in per_stand(b):
        with col:
            st.subheader(f"{a['code']}: программы")
            if a["empty"] or a["programs"].empty:
                st.info("Нет данных за период")
                continue
            p = a["programs"].copy()
            by_run = p["run_s"].sum() > 0
            value = "run_share" if by_run else "loaded_share"
            p["label"] = p[value].map(lambda v: f"{v:.1f} %")
            st.caption("Доля времени в статусе «Работа»" if by_run
                       else "Доля времени, когда программа была загружена")
            chart(f"an_prog_{a['code']}", dc.share_bar, p, "name", value, "label", "%",
                  height=max(220, 60 + 34 * len(p)))
            table(p, {"name": "Программа", "run_time": "Выполнялась", "run_share": "Доля работы, %",
                      "launches": "Запусков", "loaded_time": "Загружена", "loaded_share": "Доля, %",
                      "program": "Полный путь"}, height=38 + 35 * min(len(p), 8))
            conclusion(concl_programs(a))


def section_onoff(b):
    frames = []
    for a in b["stands"].values():
        if a["empty"]:
            continue
        iv = dd.intervals(a["oo"], "state", POLL_SEC)
        iv["lane"] = a["code"]
        iv["label"] = iv["value"].map({"online": "Online", "offline": "Offline"})
        frames.append(iv)
    st.markdown("**Online / offline во времени** (пустые места — нет данных)")
    chart("an_onoff_bands", dc.bands,
          pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(), ONOFF_COLORS,
          height=200)
    for col, a in per_stand(b):
        with col:
            st.subheader(a["code"])
            if a["empty"]:
                st.info("Нет данных за период")
                continue
            span = a["coverage"]["span_s"]
            m = st.columns(3, border=True)
            m[0].metric("Online", dd.fmt_hms(a["online_s"]), f"{an.pct(a['online_s'], span):.1f} %",
                        delta_color="off")
            m[1].metric("Offline", dd.fmt_hms(a["offline_s"]), f"{an.pct(a['offline_s'], span):.1f} %",
                        delta_color="off")
            nd = a["coverage"]["nodata_s"]
            m[2].metric("Нет данных", dd.fmt_hms(nd), f"{an.pct(nd, span):.1f} %", delta_color="off")
            polls = a["polls"]
            st.caption(f"Опросов стенда: {polls['ok']} успешных, {polls['fail']} без ответа "
                       f"({an.pct(polls['fail'], polls['ok'] + polls['fail']):.1f} %).")
            st.markdown("**Эпизоды offline**")
            table(a["offline_episodes"], {"start": "Начало", "end": "Конец", "duration": "Длительность"},
                  height=200)
            conclusion(concl_onoff(a, b["threshold"]))


def section_errors(b):
    for col, a in per_stand(b):
        with col:
            st.subheader(f"{a['code']}: ошибки")
            if a["empty"]:
                st.info("Нет данных за период")
                continue
            occ = a["errors"]
            m = st.columns(3, border=True)
            m[0].metric("Возникновений", len(occ))
            m[1].metric("Время в ошибке", dd.fmt_hms(a["error_time_s"]))
            m[2].metric("Разных номеров", len(a["errors_by_number"]))
            if occ.empty:
                conclusion(concl_errors(a))
                continue
            st.markdown("**Количество по номерам ошибок**")
            chart(f"an_err_bar_{a['code']}", dc.count_bar, a["errors_by_number"], "numbers", "count",
                  "count", "Номер ошибки", "Количество")
            view = occ.copy()
            view["program_name"] = view["program"].map(dd.basename)
            view["duration"] = view["duration_s"].map(dd.fmt_hms)
            view[["percent", "temp", "hum"]] = view[["percent", "temp", "hum"]].astype(float).round(1)
            table(view, {"start": "Возникла", "duration": "Длительность", "numbers": "Номер",
                         "text": "Текст", "action": "Что сделать", "program_name": "Программа",
                         "percent": "Выполнение, %", "temp": "Температура, °C",
                         "hum": "Влажность, %"}, height=320)
            st.caption(f"Температура и влажность: {a['sensor_source']} (ближайшее показание "
                       f"к моменту ошибки, не дальше 15 мин).")
            download(view.drop(columns=["end"], errors="ignore"), f"errors_{a['code']}.csv",
                     f"dl_err_{a['code']}")
            conclusion(concl_errors(a))


def section_demo_programs(b):
    p = b["demo"]["programs"]
    if p.empty:
        st.info("Нет данных о программах демо ЧПУ за период")
        return
    p = p.copy()
    p["label"] = p["share"].map(lambda v: f"{v:.1f} %")
    chart("an_demo_prog", dc.share_bar, p, "name", "share", "label", "% времени",
          height=max(220, 60 + 34 * len(p)))
    table(p, {"name": "Программа", "time": "Время", "share": "Доля, %"},
          height=38 + 35 * min(len(p), 10))
    conclusion(concl_demo_programs(b["demo"]))


def section_th(b, flag):
    pairs = b["pairs"]
    if pairs.empty:
        st.info("Нет данных о температуре и влажности демо ЧПУ за период")
        return
    m = st.columns(3, border=True)
    m[0].metric("Точных совпадений", int(pairs["eq_exact"].sum()))
    m[1].metric("С округлением до 0,1", int(pairs["eq_01"].sum()))
    m[2].metric("С округлением до целых", int(pairs["eq_int"].sum()))
    chart("an_th", dc.th_chart, pairs, flag, height=330)
    ep = an.equal_episodes(pairs, flag)
    st.markdown(f"**Дата и время, когда температура равна влажности** ({len(ep)} эпизодов)")
    view = ep.copy()
    if not view.empty:
        view["Начало"] = view["start"].map(fmt_dt)
        view["Конец"] = view["end"].map(fmt_dt)
        st.dataframe(view[["Начало", "Конец", "t", "h", "n"]].rename(
            columns={"t": "Температура", "h": "Влажность", "n": "Показаний"}),
            hide_index=True, width="stretch", height=300)
        download(view, "temp_equals_humidity.csv", "dl_th")
    else:
        st.info("При выбранной точности совпадений нет — попробуйте округление")
    conclusion(concl_th(pairs))


def section_longest(b):
    s, runs = b["demo"]["summary"], b["demo"]["runs"]
    if s.empty:
        st.info("Нет данных о прогонах программ за период")
        return
    table(s, {"program": "Программа", "runs": "Прогонов", "complete": "Полных",
              "complete_mean": "Средний полный прогон", "complete_max": "Самый долгий полный",
              "est_mean": "Оценка полного цикла"}, height=38 + 35 * min(len(s), 10))
    st.markdown("**Длительность прогонов (последние 80)**")
    chart("an_runs", dc.runs_bar, runs, height=320)
    conclusion(concl_longest(b["demo"]))


def section_sensors(b):
    stats = b["stats"]
    if stats.empty:
        st.info("Нет данных датчиков за период")
        return
    table(stats, {"name": "Датчик", "topic": "Топик", "count": "Показаний", "min": "Мин",
                  "mean": "Среднее", "max": "Макс"}, height=38 + 35 * min(len(stats), 10))
    st.caption("Датчики у стендов (sensor/*), если их нет в таблице, за период данных не передавали.")


def render_analytics_top():
    status_line(get_repo(), datetime.now())


def page_analytics():
    st.title("Аналитика по накопленным данным")
    live(render_analytics_top)
    period = current_period()
    st.markdown(f"Период анализа: **{period.text}** — выбирается в боковой панели слева "
                f"(«Последние» или «Интервал» с конкретными датой и временем).")
    c = st.columns([2, 2, 1], vertical_alignment="bottom")
    thr_label = c[0].selectbox("Порог offline (время работы ядра не меняется)",
                               list(AN_THRESHOLDS), key="an_thr")
    prec = c[1].selectbox("Сравнение температуры и влажности", list(AN_PRECISION),
                          key="an_prec")
    if c[2].button("Пересчитать"):
        st.session_state["an_nonce"] = st.session_state.get("an_nonce", 0) + 1
    b = analytics_bundle(get_repo(), period.key, period.text, AN_THRESHOLDS[thr_label],
                         st.session_state.get("an_nonce", 0))
    firsts = [a["coverage"]["first"] for a in b["stands"].values() if not a["empty"]]
    lasts = [a["coverage"]["last"] for a in b["stands"].values() if not a["empty"]]
    st.caption(f"Рассчитано в {b['computed_at']:%H:%M:%S} по данным "
               f"с {fmt_dt(min(firsts)) if firsts else '—'} по {fmt_dt(max(lasts)) if lasts else '—'}. "
               + ("" if period.fixed else
                  "Сбор продолжается — нажмите «Пересчитать», чтобы учесть новые данные."))
    section = st.radio("Раздел", AN_SECTIONS, horizontal=True, key="an_section",
                       label_visibility="collapsed")
    st.divider()
    handlers = {
        "Итоги": lambda: section_summary(b),
        "Статусы": lambda: (section_shares(b, "status", "статусе", dd.STATUS_COLORS,
                                           "статус канала 1"), status_help()),
        "Программы": lambda: section_programs(b),
        "Режимы": lambda: (section_shares(b, "mode", "режиме", dd.MODE_COLORS, "режим канала 1"),
                           status_help()),
        "Online / offline": lambda: section_onoff(b),
        "Ошибки": lambda: section_errors(b),
        "Программы демо ЧПУ": lambda: section_demo_programs(b),
        "Температура и влажность": lambda: section_th(b, AN_PRECISION[prec]),
        "Длительность программ": lambda: section_longest(b),
        "Датчики": lambda: section_sensors(b),
        "Схема базы данных": section_erd,
    }
    handlers.get(section, lambda: section_summary(b))()


# ---------------------------------------------------------------------------
# Страница «Архив данных»: данные за любой интервал таблицей, графиком и файлом
# ---------------------------------------------------------------------------
ARCHIVE_SETS = ["Состояние стендов", "Положение осей", "Демо ЧПУ токарного станка",
                "Датчики", "События"]
STANDS = {"id3 — набор тестовых программ": 3, "id5 — гравировальный станок": 5}
STATE_VIEWS = ["Только изменения", "Все опросы"]
PLANES = {"X–Y": ("X", "Y"), "X–Z": ("X", "Z"), "Y–Z": ("Y", "Z")}
ARCHIVE_SHOW = 20000      # строк в таблице на странице (в файле — все)
ARCHIVE_MAX_RAW = 300000  # больше записей без шага не выводим — предлагаем шаг
EVENT_TYPES = ["error", "error_cleared", "offline", "online", "no_connection", "connection_restored"]


@st.cache_data(ttl=60, show_spinner="Загружаю данные за интервал…")
def archive_data(_repo, kind: str, pkey: tuple, mid: int, opt: str, step_label: str,
                 types: tuple) -> dict:
    """Данные выбранного набора за период: исходные записи (для графиков) и таблица."""
    since, until = period_bounds(pkey)
    step = ar.STEPS.get(step_label)
    topics = _repo.topics()
    names = dict(zip(topics["topic"], topics["description"]))
    if kind == "Состояние стендов":
        raw = _repo.states(mid, since, until)
        tbl = (ar.state_changes(raw, STATUS_RU, MODE_RU, POLL_SEC) if opt == STATE_VIEWS[0]
               else ar.state_rows(raw, STATUS_RU, MODE_RU))
        return {"raw": raw, "table": tbl}
    if kind == "Положение осей":
        raw = _repo.axes_series(mid, since, until=until)
        return {"raw": raw, "table": ar.axes_wide(raw, step), "summary": ar.axes_summary(raw)}
    if kind == "Демо ЧПУ токарного станка":
        demo_topics = [DEMO["x"], DEMO["z"], DEMO["percent"], DEMO["program"],
                       DEMO["temp"], DEMO["hum"]]
        raw = _repo.mqtt_series(demo_topics, since, until)
        demo_names = {DEMO["x"]: "X, мм", DEMO["z"]: "Z, мм", DEMO["percent"]: "Выполнение, %",
                      DEMO["program"]: "Программа", DEMO["temp"]: "Температура, °C",
                      DEMO["hum"]: "Влажность, %"}
        return {"raw": raw, "table": ar.mqtt_table(raw, demo_names, step,
                                                   text_topics=(DEMO["program"],))}
    if kind == "Датчики":
        sensor_topics = [t for t in topics["topic"]
                         if t.startswith("demodata/") or t.startswith("sensor/")]
        raw = _repo.mqtt_series(sensor_topics, since, until)
        sensor_names = {t: names.get(t, t) for t in sensor_topics}
        raw = raw.assign(description=raw["topic"].map(sensor_names))
        return {"raw": raw, "table": ar.mqtt_table(raw, sensor_names, step)}
    ev = _repo.events(since, None, list(types), limit=100000, until=until)
    return {"raw": ev, "table": ar.events_table(ev)}


@st.cache_data(ttl=60, show_spinner="Готовлю файл…")
def archive_files(_repo, kind, pkey, mid, opt, step_label, types, sheet: str):
    tbl = archive_data(_repo, kind, pkey, mid, opt, step_label, types)["table"]
    return ar.to_csv_bytes(tbl), (ar.to_xlsx_bytes(tbl, sheet) if len(tbl) <= 100000 else None)


def archive_table(df: pd.DataFrame, height: int = 420):
    """Таблица архива: время в формате ДД.ММ.ГГГГ ЧЧ:ММ:СС, первые ARCHIVE_SHOW строк."""
    if df.empty:
        st.info("За выбранный период записей нет.")
        return
    config = {c: st.column_config.DatetimeColumn(c, format="DD.MM.YYYY HH:mm:ss")
              for c in df.columns if pd.api.types.is_datetime64_any_dtype(df[c])}
    shown = df.head(ARCHIVE_SHOW)
    st.dataframe(shown, hide_index=True, width="stretch", height=height, column_config=config)
    if len(df) > ARCHIVE_SHOW:
        st.caption(f"На странице — первые {fmt_int(ARCHIVE_SHOW)} строк из {fmt_int(len(df))}; "
                   f"в файле — все строки.")


def archive_downloads(args: tuple, period: Period, first_ts, prefix: str, sheet: str):
    csv_bytes, xlsx_bytes = archive_files(get_repo(), *args, sheet)
    since = max(period.since, pd.Timestamp(first_ts).to_pydatetime()) if first_ts is not None \
        else period.since
    c = st.columns(3)
    c[0].download_button("⬇ Скачать для Excel (CSV)", csv_bytes,
                         ar.file_name(prefix, since, period.end, "csv"), "text/csv",
                         key=f"dl_csv_{prefix}", width="stretch")
    if xlsx_bytes is not None:
        c[1].download_button("⬇ Скачать файл Excel (XLSX)", xlsx_bytes,
                             ar.file_name(prefix, since, period.end, "xlsx"),
                             "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                             key=f"dl_xlsx_{prefix}", width="stretch")
    else:
        c[1].caption("Файл XLSX: нужна библиотека openpyxl (pip install openpyxl) "
                     "или выберите шаг побольше. CSV открывается в Excel так же.")


def archive_availability(repo: dd.Repo, period: Period, empty: bool):
    with st.expander("Когда шёл сбор данных (по часам)", expanded=empty):
        full = ar.availability_view(cached_availability(repo, ("recent", "Весь период")), POLL_SEC)
        ranges = ar.collected_ranges(full)
        first, last = cached_bounds(repo)
        if ranges and first is not None and last is not None:  # уточняем края по самим данным
            ranges[0] = (max(ranges[0][0], pd.Timestamp(first)), ranges[0][1])
            ranges[-1] = (ranges[-1][0], min(ranges[-1][1], pd.Timestamp(last)))
        if ranges:
            parts = [f"{a:%d.%m.%Y %H:%M} – {b:%d.%m.%Y %H:%M}" for a, b in ranges[-10:]]
            st.markdown("**Сбор шёл:** " + "; ".join(parts) +
                        (f" (показаны последние 10 из {len(ranges)})" if len(ranges) > 10 else ""))
        st.caption("Столбцы — доля опросов стенда с ответом за каждый час (100 % — стенд отвечал "
                   f"на каждый опрос раз в {POLL_SEC:.0f} с). Линия — сообщения MQTT за час. "
                   "Выбирайте интервал там, где есть столбцы или линия.")
        chart("arch_avail", dc.availability_bars, full, height=260,
              empty="Данных пока нет — проверьте, что сборщик запущен.")


def page_archive():
    st.title("Архив данных")
    repo, period = get_repo(), current_period()
    st.markdown(f"Данные **{period.text}**. Период выбирается в боковой панели слева: "
                f"«Интервал» — конкретные дата и время начала и конца.")
    counts = cached_counts(repo, period.key)
    empty = counts["stands"] + counts["mqtt"] == 0
    archive_availability(repo, period, empty)
    if empty:
        st.warning("За выбранный период данных нет. Выберите интервал, когда шёл сбор "
                   "(см. блок выше).")
        return

    kind = st.radio("Что показать", ARCHIVE_SETS, horizontal=True, key="arch_set")
    mid, opt, step_label, types = 0, "", "Все записи", ()
    c = st.columns(3)
    if kind in ("Состояние стендов", "Положение осей"):
        mid = STANDS[c[0].selectbox("Стенд", list(STANDS), key="arch_stand")]
    if kind == "Состояние стендов":
        opt = c[1].radio("Строки таблицы", STATE_VIEWS, key="arch_state_view", horizontal=True,
                         help="«Только изменения» — одна строка на каждый промежуток, пока не "
                              "менялись статус, режим, программа и ошибка. «Все опросы» — "
                              "строка на каждый ответ стенда (раз в 5 с).")
    elif kind == "События":
        types = tuple(st.multiselect(
            "Типы событий", EVENT_TYPES, default=EVENT_TYPES, key="arch_types",
            format_func=lambda t: dd.EVENT_RU.get(t, t)))
    else:
        step_label = (c[1] if kind == "Положение осей" else c[0]).selectbox(
            "Шаг таблицы", list(ar.STEPS), key="arch_step",
            help="«Все записи» — каждое показание. «1 минута», «5 минут», «1 час» — средние "
                 "значения за каждый шаг (для программы — последняя за шаг).")
        if step_label == "Все записи":
            raw_n = counts["mqtt"] if kind in ("Демо ЧПУ токарного станка", "Датчики") \
                else counts["stands"] * 7 // 2
            if raw_n > ARCHIVE_MAX_RAW:
                st.info(f"За этот период около {fmt_int(raw_n)} записей — слишком много для "
                        f"таблицы. Выберите шаг «1 минута» или больше либо сократите интервал.")
                return

    if kind == "События" and not types:
        st.info("Выберите хотя бы один тип событий.")
        return
    args = (kind, period.key, mid, opt, step_label, types)
    data = archive_data(repo, *args)
    raw, tbl = data["raw"], data["table"]
    first_ts = raw["ts"].min() if not raw.empty else None
    if raw.empty:
        st.info("За выбранный период в этом наборе записей нет.")
        return
    st.caption(f"Записи с {raw['ts'].min():%d.%m.%Y %H:%M:%S} по {raw['ts'].max():%d.%m.%Y %H:%M:%S}")

    if kind == "Состояние стендов":
        st_iv = dd.intervals(raw, "channel_status", POLL_SEC, now=period.end)
        md_iv = dd.intervals(raw, "channel_mode", POLL_SEC, now=period.end)
        st.markdown("**Статус и режим канала во времени**")
        chart("arch_timeline", dc.status_timeline, st_iv, md_iv, STATUS_RU, MODE_RU, height=230)
        st.markdown(f"**Журнал состояний: {len(tbl)} строк**")
        archive_table(tbl)
        archive_downloads(args, period, first_ts, f"sostoyanie_id{mid}", "Состояние")
        status_help()

    elif kind == "Положение осей":
        lin = raw[raw["axis"].isin(dd.LINEAR_AXES)]
        rot = raw[~raw["axis"].isin(dd.LINEAR_AXES)]
        st.markdown("**Где были оси за период**")
        summary = data["summary"]
        st.dataframe(summary, hide_index=True, width="stretch", height=38 + 35 * len(summary))
        st.caption("«В начале» и «В конце» — положение в первом и последнем опросе периода; "
                   "«Пройденный путь» — сумма перемещений линейной оси. " + ROTARY_NOTE)
        c1, c2 = st.columns([3, 2])
        with c1:
            st.markdown("**Линейные оси X, Y, Z во времени, мм**")
            chart("arch_axes_lin", dc.lines, dd.downsample(lin, "position_mm", by="axis"),
                  "position_mm", "axis", "мм")
        with c2:
            plane = st.radio("Траектория в плоскости", list(PLANES), horizontal=True,
                             key="arch_plane")
            a_ax, b_ax = PLANES[plane]
            chart("arch_path", dc.path2d, ar.axes_path(raw, a_ax, b_ax), a_ax, b_ax)
        if not rot.empty:
            st.markdown("**Поворотные оси и шпиндели (B, C, S, S2)**")
            chart("arch_axes_rot", dc.lines, dd.downsample(rot, "position_mm", by="axis"),
                  "position_mm", "axis", "угловое положение", height=260)
        st.markdown(f"**Положение осей канала 1 таблицей: {len(tbl)} строк**"
                    + ("" if step_label == "Все записи" else f" (средние за {step_label})"))
        archive_table(tbl)
        archive_downloads(args, period, first_ts, f"osi_id{mid}", "Оси")

    elif kind == "Демо ЧПУ токарного станка":
        names = {DEMO["x"]: "X", DEMO["z"]: "Z", DEMO["percent"]: "Выполнение, %",
                 DEMO["temp"]: "Температура, °C", DEMO["hum"]: "Влажность, %"}
        num = raw[raw["topic"].isin(list(names))].assign(name=lambda d: d["topic"].map(names))
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("**Оси X, Z и процент выполнения**")
            part = num[num["topic"].isin([DEMO["x"], DEMO["z"], DEMO["percent"]])]
            chart("arch_demo_axes", dc.lines, dd.downsample(part, by="name"), "value", "name",
                  "мм / %")
        with c2:
            st.markdown("**Траектория инструмента Z–X за период**")
            chart("arch_demo_path", dc.trajectory, dd.trajectory(raw, DEMO["x"], DEMO["z"]))
        st.markdown(f"**Таблица: {len(tbl)} строк**"
                    + ("" if step_label == "Все записи" else f" (средние за {step_label})"))
        archive_table(tbl)
        archive_downloads(args, period, first_ts, "demo_chpu", "Демо ЧПУ")

    elif kind == "Датчики":
        st.markdown("**Температура и влажность**")
        chart("arch_sensors", dc.lines, dd.downsample(raw, by="description"), "value",
              "description", "°C / %")
        st.markdown(f"**Таблица: {len(tbl)} строк**"
                    + ("" if step_label == "Все записи" else f" (средние за {step_label})"))
        archive_table(tbl)
        archive_downloads(args, period, first_ts, "datchiki", "Датчики")

    else:
        ev = raw.assign(event_ru=raw["event_type"].map(dd.EVENT_RU).fillna(raw["event_type"]))
        c1, _ = st.columns(2)
        with c1:
            chart("arch_events", dc.events_bar, ev, height=260)
        st.markdown(f"**Журнал событий: {len(tbl)} записей**")
        archive_table(tbl)
        archive_downloads(args, period, first_ts, "sobytiya", "События")


# ---------------------------------------------------------------------------
# Страница «Архитектура»
# ---------------------------------------------------------------------------
def page_architecture():
    st.title("Архитектура системы")
    st.markdown("**Компоненты системы и потоки данных**")
    show_svg(ASSETS / "architecture.svg", 1100)
    st.markdown(
        "- **Сбор:** MQTT-подписка на 12 топиков и опрос JSON стендов каждые 5 с; ответ стенда "
        "сохраняется целиком (raw_json) и разбирается по названиям разделов (cnc_state, cnc_axis, "
        "cnc_error).\n"
        "- **События:** ошибка и её снятие, offline/online по «Времени работы ядра», потеря и "
        "восстановление связи; уведомления на почту приходят сводкой раз в 10 минут — одно "
        "письмо со списком событий и временем каждого (включаются переключателем); "
        "на дашборде — всплывающее уведомление.\n"
        "- **Хранение:** MySQL, 9 таблиц, все записи с меткой времени.\n"
        "- **Визуализация:** Streamlit + Plotly; показатели обновляются каждые 5 с, графики — реже.\n"
        "- **Аналитика:** pandas, расчёт по времени с учётом разрывов в данных; "
        "любой период — от последних 15 минут до конкретного интервала по датам.\n"
        "- **Архив:** данные за выбранный интервал таблицей и графиком, выгрузка в Excel.")
    st.markdown("**Схема базы данных (ERD)**")
    show_svg(ASSETS / "erd.svg", 900)


# ---------------------------------------------------------------------------
# Навигация и боковая панель
# ---------------------------------------------------------------------------
# Меню слева сгруппировано по разделам:
#   «Стенды ЧПУ» — общий обзор и реальные стенды id3 и id5 (опрос JSON);
#   «Данные MQTT-брокера» — демо ЧПУ токарного станка и датчики температуры и влажности;
#   «Анализ и история» — журнал событий, аналитика, архив данных за любой интервал;
#   «О системе» — архитектура и схема БД.
PERIOD_PAGES = {"id3", "id5", "demo", "sensors", "events", "analytics", "archive"}

# Значения переключателей периода сохраняются при переходе на страницы, где их нет
for _k in PERIOD_KEYS + ("chart_refresh", "auto"):
    if _k in st.session_state:
        st.session_state[_k] = st.session_state[_k]

nav = st.navigation({
    "Стенды ЧПУ": [
        st.Page(page_overview, title="Обзор всех источников", icon=":material/dashboard:",
                url_path="overview", default=True),
        st.Page(page_id3, title="Стенд id3: тестовые программы",
                icon=":material/precision_manufacturing:", url_path="id3"),
        st.Page(page_id5, title="Стенд id5: гравировальный станок",
                icon=":material/precision_manufacturing:", url_path="id5"),
    ],
    "Данные MQTT-брокера": [
        st.Page(page_demo, title="Демо ЧПУ токарного станка",
                icon=":material/settings_input_component:", url_path="demo"),
        st.Page(page_sensors, title="Датчики температуры и влажности",
                icon=":material/thermostat:", url_path="sensors"),
    ],
    "Анализ и история": [
        st.Page(page_events, title="Журнал событий", icon=":material/notifications:",
                url_path="events"),
        st.Page(page_analytics, title="Аналитика", icon=":material/analytics:",
                url_path="analytics"),
        st.Page(page_archive, title="Архив данных", icon=":material/history:",
                url_path="archive"),
    ],
    "О системе": [
        st.Page(page_architecture, title="Архитектура и база данных",
                icon=":material/account_tree:", url_path="architecture"),
    ],
})
current = getattr(nav, "url_path", "") or "overview"

with st.sidebar:
    st.markdown(NO_FADE_CSS, unsafe_allow_html=True)
    if current in PERIOD_PAGES:
        try:
            sidebar_period(get_repo())
        except Exception as exc:
            st.error(f"Не удалось прочитать данные: {exc}. Проверьте, что MySQL запущен.")
    if current != "architecture":
        sidebar_refresh()
    st.caption("Источник данных: MySQL, база cnc_monitoring. "
               "Данные собирает collector.py.")

nav.run()
