"""
Построение графиков дашборда (Plotly). Каждая функция возвращает фигуру
или None, если данных для графика нет.

uirevision="keep" — при обновлении данных Plotly сохраняет масштаб,
выбранные пользователем серии в легенде и положение графика.
"""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

from dash_data import AXIS_ORDER, LINEAR_AXES, MODE_COLORS, STATUS_COLORS

LEGEND = dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0, title_text="")

# Круговые диаграммы: проценты только внутри секторов (мелкие скрываются, чтобы не вылезать
# за рамку), названия — в легенде справа, подробности — при наведении
PIE_TEXT = dict(textinfo="percent", textposition="inside", insidetextorientation="horizontal")
PIE_LAYOUT = dict(margin=dict(l=10, r=10, t=10, b=10), uirevision="keep", showlegend=True,
                  legend=dict(orientation="v", yanchor="middle", y=0.5, xanchor="left", x=1.02,
                              title_text=""),
                  uniformtext=dict(minsize=10, mode="hide"))


def _finish(fig, height=300, **layout):
    fig.update_layout(height=height, margin=dict(l=10, r=10, t=30, b=10),
                      legend=LEGEND, uirevision="keep", **layout)
    fig.update_xaxes(title_text=None)
    return fig


def _label_colors(status_ru: dict, mode_ru: dict) -> dict:
    colors = {status_ru.get(k, k): c for k, c in STATUS_COLORS.items()}
    colors.update({mode_ru.get(k, k): c for k, c in MODE_COLORS.items()})
    return colors


def status_timeline(status_iv, mode_iv, status_ru, mode_ru):
    """Полосы «статус канала» и «режим канала» во времени."""
    frames = []
    for iv, lane, names in ((status_iv, "Статус канала", status_ru),
                            (mode_iv, "Режим канала", mode_ru)):
        if not iv.empty:
            f = iv.copy()
            f["lane"] = lane
            f["label"] = f["value"].map(lambda v: names.get(v, v))
            f["Длительность, с"] = f["duration_s"].round(0)
            frames.append(f)
    if not frames:
        return None
    df = pd.concat(frames, ignore_index=True)
    fig = px.timeline(df, x_start="start", x_end="end", y="lane", color="label",
                      color_discrete_map=_label_colors(status_ru, mode_ru),
                      hover_data={"Длительность, с": True, "lane": False})
    fig.update_yaxes(title_text=None, categoryorder="array",
                     categoryarray=["Режим канала", "Статус канала"])
    return _finish(fig, height=230)


def status_pie(status_iv, status_ru):
    """Доля времени в каждом статусе за период (кольцевая диаграмма)."""
    if status_iv.empty:
        return None
    df = status_iv.groupby("value", as_index=False)["duration_s"].sum()
    df = df[df["duration_s"] > 0]
    if df.empty:
        return None
    labels = [status_ru.get(v, v) for v in df["value"]]
    colors = [STATUS_COLORS.get(v, "#9A9A9A") for v in df["value"]]
    hours = [f"{h:.2f}" for h in df["duration_s"] / 3600]
    fig = go.Figure(go.Pie(
        labels=labels, values=list(df["duration_s"]), hole=0.5, sort=False,
        marker=dict(colors=colors), customdata=hours, **PIE_TEXT,
        hovertemplate="%{label}<br>%{customdata} ч (%{percent})<extra></extra>"))
    fig.update_layout(height=300, **PIE_LAYOUT)
    return fig


def percent_line(states):
    if states.empty or states["program_percent"].dropna().empty:
        return None
    fig = px.line(states, x="ts", y="program_percent", line_shape="hv",
                  hover_data={"program": True})
    fig.update_yaxes(title_text="%", range=[0, 105])
    fig.update_traces(line_color="#2E9E5B")
    return _finish(fig, height=300)


def axes_bar(axes):
    """Текущее положение линейных осей X, Y, Z канала 1."""
    df = axes[(axes["channel"] == 1) & (axes["axis"].isin(LINEAR_AXES))].copy()
    if df.empty:
        return None
    df["order"] = df["axis"].map(lambda a: AXIS_ORDER.index(a) if a in AXIS_ORDER else 99)
    df = df.sort_values("order")
    fig = px.bar(df, x="axis", y="position_mm", text="position_mm")
    fig.update_traces(texttemplate="%{y:.3f}", marker_color="#3B7DD8")
    fig.update_yaxes(title_text="мм")
    return _finish(fig, height=300)


def lines(df, y, color, y_title, height=300, shape="linear"):
    if df.empty:
        return None
    fig = px.line(df, x="ts", y=y, color=color, line_shape=shape)
    fig.update_yaxes(title_text=y_title)
    return _finish(fig, height=height)


def trajectory(df):
    """Траектория инструмента в плоскости Z–X (токарный станок)."""
    if df.empty:
        return None
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["z"], y=df["x"], mode="lines+markers", name="Траектория",
                             line=dict(color="#9AB8DA", width=1),
                             marker=dict(size=4, color="#3B7DD8")))
    last = df.iloc[-1]
    fig.add_trace(go.Scatter(x=[last["z"]], y=[last["x"]], mode="markers",
                             name="Текущее положение",
                             marker=dict(size=12, color="#D9433B")))
    fig.update_xaxes(title_text="Z, мм")
    fig.update_yaxes(title_text="X, мм")
    fig.update_layout(height=320, margin=dict(l=10, r=10, t=30, b=10), legend=LEGEND,
                      uirevision="keep")
    return fig


def events_bar(events):
    if events.empty:
        return None
    df = events.groupby(["code", "event_ru"], as_index=False).size()
    fig = px.bar(df, x="event_ru", y="size", color="code", barmode="group", text="size")
    fig.update_yaxes(title_text="Количество")
    fig.update_xaxes(title_text="")
    fig.update_layout(bargap=0.45, bargroupgap=0.1)  # столбцы уже, с промежутками
    return _finish(fig, height=280)


# ---------------------------------------------------------------------------
# Графики страницы «Аналитика»
# ---------------------------------------------------------------------------
def share_pie(df, colors=None, height=320):
    """Кольцевая диаграмма долей времени (таблица из analytics.shares)."""
    if df.empty or df["seconds"].sum() <= 0:
        return None
    fig = go.Figure(go.Pie(
        labels=list(df["name"]), values=list(df["seconds"]), hole=0.5, sort=False,
        customdata=list(df["time"]), **PIE_TEXT,
        hovertemplate="%{label}<br>%{customdata} (%{percent})<extra></extra>"))
    if colors:
        fig.update_traces(marker=dict(colors=[colors.get(c, "#9A9A9A") for c in df["code"]]))
    fig.update_layout(height=height, **PIE_LAYOUT)
    return fig


def share_bar(df, label_col, value_col, text_col, x_title, color="#3B7DD8"):
    """Горизонтальные столбцы (например, доля времени по программам)."""
    if df.empty or df[value_col].sum() <= 0:
        return None
    d = df.sort_values(value_col)
    fig = go.Figure(go.Bar(x=list(d[value_col]), y=list(d[label_col]), orientation="h",
                           text=list(d[text_col]), textposition="auto", marker_color=color))
    fig.update_xaxes(title_text=x_title)
    fig.update_yaxes(title_text=None, type="category")
    fig.update_layout(height=max(220, 60 + 34 * len(d)), margin=dict(l=10, r=10, t=10, b=10),
                      uirevision="keep")
    return fig


def bands(df, colors, height=220):
    """Полосы состояний во времени (столбцы start, end, lane, label)."""
    if df.empty:
        return None
    fig = px.timeline(df, x_start="start", x_end="end", y="lane", color="label",
                      color_discrete_map=colors)
    fig.update_yaxes(title_text=None)
    return _finish(fig, height=height)


def count_bar(df, x, y, text, x_title, y_title, color="#D9433B"):
    if df.empty:
        return None
    fig = go.Figure(go.Bar(x=list(df[x].astype(str)), y=list(df[y]), text=list(df[text]),
                           textposition="auto", marker_color=color))
    fig.update_xaxes(title_text=x_title, type="category")
    fig.update_yaxes(title_text=y_title)
    fig.update_layout(height=300, margin=dict(l=10, r=10, t=10, b=10), uirevision="keep")
    return fig


def th_chart(pairs, flag, max_points=3000):
    """Температура и влажность демо ЧПУ + отметки моментов, когда они равны."""
    if pairs.empty:
        return None
    step = -(-len(pairs) // max_points)
    base = pairs.iloc[::step]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=base["ts"], y=base["t"], mode="lines", name="Температура, °C",
                             line=dict(color="#D9433B", width=1)))
    fig.add_trace(go.Scatter(x=base["ts"], y=base["h"], mode="lines", name="Влажность, %",
                             line=dict(color="#3B7DD8", width=1)))
    eq = pairs[pairs[flag]].tail(2000)
    if not eq.empty:
        fig.add_trace(go.Scatter(x=eq["ts"], y=eq["t"], mode="markers", name="Температура = влажность",
                                 marker=dict(size=9, color="#2E9E5B", symbol="diamond")))
    return _finish(fig, height=330)


def runs_bar(runs, max_runs=80):
    """Длительность каждого прогона программы, мин (полные прогоны — сплошные)."""
    if runs.empty:
        return None
    r = runs.tail(max_runs).copy()
    r["Длительность, мин"] = (r["duration_s"] / 60).round(2)
    r["Прогон"] = r["complete"].map({True: "полный", False: "неполный"})
    fig = px.bar(r, x="start", y="Длительность, мин", color="program", pattern_shape="Прогон",
                 pattern_shape_map={"полный": "", "неполный": "/"},
                 hover_data={"p_start": True, "p_max": True})
    fig.update_yaxes(title_text="мин")
    return _finish(fig, height=320)


# ---------------------------------------------------------------------------
# Графики страницы «Архив данных»
# ---------------------------------------------------------------------------
def availability_bars(av):
    """
    Наличие данных по часам: столбцы — доля опросов стенда с ответом, %;
    линия — сколько сообщений MQTT пришло за час (правая шкала).
    """
    if av.empty:
        return None
    fig = go.Figure()
    colors = {"id3": "#3B7DD8", "id5": "#2E9E5B"}
    stands = av[av["source"] != "MQTT"]
    for code, g in stands.groupby("source", sort=True):
        fig.add_trace(go.Bar(
            x=g["hour"] + pd.Timedelta(minutes=30), y=g["pct"], name=f"{code}: % опросов с ответом",
            marker_color=colors.get(code, "#8E6CC4"),
            customdata=g["n"],
            hovertemplate="%{x|%d.%m %H}:00–%{x|%H}:59<br>%{y:.0f} % (%{customdata} ответов)"
                          f"<extra>{code}</extra>"))
    mq = av[av["source"] == "MQTT"]
    if not mq.empty:
        fig.add_trace(go.Scatter(
            x=mq["hour"] + pd.Timedelta(minutes=30), y=mq["n"], name="MQTT: сообщений за час",
            yaxis="y2", mode="lines+markers", line=dict(color="#E0A030", width=2),
            hovertemplate="%{x|%d.%m %H}:00–%{x|%H}:59<br>%{y} сообщений<extra>MQTT</extra>"))
    fig.update_layout(
        barmode="group", bargap=0.15,
        yaxis=dict(title_text="% опросов с ответом", range=[0, 105]),
        yaxis2=dict(title_text="сообщений MQTT", overlaying="y", side="right",
                    showgrid=False, rangemode="tozero"),
        margin=dict(l=10, r=10, t=30, b=10), legend=LEGEND, uirevision="keep")
    return fig


def path2d(df, a, b):
    """Траектория в плоскости двух осей за интервал: начало — зелёная точка, конец — красная."""
    if df.empty:
        return None
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df[a], y=df[b], mode="lines", name="Траектория",
                             line=dict(color="#7FA6D6", width=1.5)))
    first, last = df.iloc[0], df.iloc[-1]
    fig.add_trace(go.Scatter(x=[first[a]], y=[first[b]], mode="markers", name="Начало интервала",
                             marker=dict(size=11, color="#2E9E5B")))
    fig.add_trace(go.Scatter(x=[last[a]], y=[last[b]], mode="markers", name="Конец интервала",
                             marker=dict(size=11, color="#D9433B")))
    fig.update_xaxes(title_text=f"{a}, мм")
    fig.update_yaxes(title_text=f"{b}, мм")
    fig.update_layout(margin=dict(l=10, r=10, t=30, b=10), legend=LEGEND, uirevision="keep")
    return fig
