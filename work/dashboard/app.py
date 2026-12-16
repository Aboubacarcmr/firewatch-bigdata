"""Dashboard FireWatch : streamlit run work/dashboard/app.py"""

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

from storage import BATCH_DIR, DATA_ROOT, STREAM_DIR, folder_summary, load_batch, load_events, load_windows

COLOR = "#e76624"
PERIODS = {"3 heures": 3, "6 heures": 6, "12 heures": 12, "24 heures": 24, "48 heures": 48}
CONFIDENCE = {"low": "Faible", "nominal": "Normale", "high": "Élevée"}
MAP_LIMIT = 3000  # au-delà, la carte devient lente dans le navigateur
HDFS_FOLDERS = {
    f"{DATA_ROOT}/raw/nasa": "Archives brutes de la NASA",
    f"{BATCH_DIR}/events": "Batch : détections nettoyées",
    f"{BATCH_DIR}/daily": "Batch : statistiques par jour",
    f"{BATCH_DIR}/monthly": "Batch : statistiques par mois",
    f"{BATCH_DIR}/geographic_cells": "Batch : statistiques par zone",
    f"{STREAM_DIR}/events": "Streaming : détections nettoyées",
    f"{STREAM_DIR}/agg_10min": "Streaming : fenêtres de 10 minutes",
}


def number(value, decimals=0):
    return f"{value:,.{decimals}f}".replace(",", " ").replace(".", ",")


def file_size(size):
    for unit in ("o", "Ko", "Mo"):
        if size < 1024:
            return f"{number(size, 0 if unit == 'o' else 1)} {unit}"
        size /= 1024
    return f"{number(size, 2)} Go"


def hdfs_error(error):
    st.error(f"HDFS ne répond pas ({type(error).__name__}). Vérifier le conteneur namenode.")


# --------------------------------------------------------------------------
# Onglet « Temps réel » : résultats du streaming
# --------------------------------------------------------------------------
def show_counters(events):
    total, frp, high, last = st.columns(4)
    total.metric("Détections", number(len(events)))
    frp.metric("FRP moyenne", f"{number(events['frp'].mean(), 1)} MW",
               help="Fire Radiative Power : puissance dégagée par le feu")
    high.metric("Confiance élevée", number((events["confidence"] == "high").sum()))
    last.metric("Dernière détection", events["event_time"].max().strftime("%d/%m %H:%M"))


def show_timeline(windows, since, now):
    st.subheader("Détections par fenêtre de 10 minutes")
    if windows.empty:
        st.info("Aucune fenêtre calculée sur cette période.")
        return
    # Une fenêtre absente signifie zéro détection : on l'affiche comme telle.
    slots = pd.date_range(since.ceil("10min"), now.floor("10min"), freq="10min")
    counts = windows.set_index("window_start")["detections"].reindex(slots, fill_value=0)
    figure = px.line(x=counts.index, y=counts.values, color_discrete_sequence=[COLOR],
                     labels={"x": "Heure du passage satellite (UTC)", "y": "Détections"})
    figure.update_traces(line_width=2, hovertemplate="%{x|%d/%m %H:%M}<br>%{y} détections<extra></extra>")
    figure.update_layout(height=300, hovermode="x", margin={"t": 10, "b": 10})
    figure.update_xaxes(tickformat="%H:%M\n%d/%m")
    figure.update_yaxes(rangemode="tozero")
    st.plotly_chart(figure, key="timeline")


def show_map(events):
    st.subheader("Carte des détections")
    points = events.nlargest(MAP_LIMIT, "frp")
    if len(events) > MAP_LIMIT:
        st.caption(f"Les {number(MAP_LIMIT)} détections les plus puissantes "
                   f"sur {number(len(events))} sont affichées.")
    points = points.assign(
        heure=points["event_time"].dt.strftime("%d/%m %H:%M"),
        confiance=points["confidence"].map(CONFIDENCE).fillna("Inconnue"),
        taille=points["frp"].clip(lower=3),  # les petits feux restent visibles
    )
    figure = px.scatter_geo(
        points, lat="latitude", lon="longitude", size="taille", size_max=22, opacity=0.6,
        color_discrete_sequence=[COLOR], custom_data=["heure", "satellite", "confiance", "frp"],
    )
    figure.update_traces(marker_line_width=0.5, hovertemplate=(
        "<b>%{customdata[3]:.1f} MW</b><br>%{customdata[0]} UTC<br>"
        "%{customdata[1]}, confiance %{customdata[2]}<br>"
        "%{lat:.2f}, %{lon:.2f}<extra></extra>"
    ))
    style_map(figure)
    st.plotly_chart(figure, key="map")
    st.caption("La taille d'un point dépend de la puissance du feu (FRP).")


def style_map(figure):
    figure.update_geos(projection_type="natural earth", showcountries=True, showland=True,
                       countrycolor="rgba(128,128,128,0.4)", coastlinecolor="rgba(128,128,128,0.6)",
                       landcolor="rgba(128,128,128,0.15)", showframe=False, bgcolor="rgba(0,0,0,0)")
    figure.update_layout(height=480, margin={"l": 0, "r": 0, "t": 0, "b": 0})


def show_distributions(events):
    left, right = st.columns(2)
    with left:
        st.subheader("Puissance des feux (FRP)")
        edges = [0, 1, 2, 5, 10, 20, 50, 100, float("inf")]
        names = ["< 1", "1-2", "2-5", "5-10", "10-20", "20-50", "50-100", "≥ 100"]
        counts = pd.cut(events["frp"], edges, labels=names, right=False).value_counts(sort=False)
        st.plotly_chart(bar_chart(counts, "FRP (MW)"), key="frp")
    with right:
        st.subheader("Niveau de confiance")
        counts = events["confidence"].value_counts().reindex(CONFIDENCE, fill_value=0)
        st.plotly_chart(bar_chart(counts.rename(CONFIDENCE), "Confiance"), key="confidence")


def bar_chart(counts, label, show_values=True):
    figure = px.bar(x=list(counts.index), y=counts.values, text=counts.values if show_values else None,
                    color_discrete_sequence=[COLOR], labels={"x": label, "y": "Détections"})
    figure.update_traces(textposition="outside", cliponaxis=False,
                         hovertemplate="%{x} : %{y} détections<extra></extra>")
    figure.update_layout(height=320, bargap=0.25, margin={"t": 25, "b": 10})
    figure.update_xaxes(type="category")
    return figure


@st.fragment(run_every="30s")
def show_realtime(hours):
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    since = now - pd.Timedelta(hours=hours)
    try:
        events = load_events(since)
        windows = load_windows(since)
    except requests.RequestException as error:
        hdfs_error(error)
        return

    st.caption(f"Actualisé à {now:%H:%M:%S} UTC, puis toutes les 30 secondes.")
    if events.empty:
        st.info("Aucune détection sur cette période. Lancer le producteur et le streaming, "
                "ou choisir une période plus longue.")
        return
    if (events["source"] == "DEMO").any():
        st.warning("Des données de démonstration fictives sont affichées.")

    show_counters(events)
    show_timeline(windows, since, now)
    show_map(events)
    show_distributions(events)
    with st.expander("Voir les dernières détections"):
        columns = ["event_time", "satellite", "latitude", "longitude", "frp", "confidence", "source"]
        st.dataframe(events.sort_values("event_time", ascending=False)[columns].head(200),
                     hide_index=True)


# --------------------------------------------------------------------------
# Onglet « Historique » : résultats du batch
# --------------------------------------------------------------------------
def show_history():
    try:
        daily, monthly, cells = (load_batch(t) for t in ("daily", "monthly", "geographic_cells"))
    except requests.RequestException as error:
        hdfs_error(error)
        return
    if daily.empty or monthly.empty or cells.empty:
        st.info("Aucun résultat historique dans HDFS. Lancer d'abord le traitement batch.")
        return

    daily = daily.assign(day=pd.to_datetime(daily["acq_date"])).sort_values("day")
    monthly = monthly.sort_values("month")
    fires = daily["fire_count"].sum()
    peak = daily.loc[daily["fire_count"].idxmax()]
    total, frp, period, busiest = st.columns(4)
    total.metric("Détections", number(fires))
    frp.metric("FRP moyenne", f"{number(daily['total_frp'].sum() / fires, 1)} MW")
    period.metric("Période", f"{daily['day'].min():%m/%y} à {daily['day'].max():%m/%y}")
    busiest.metric("Jour le plus actif", f"{peak['day']:%d/%m/%Y}",
                   help=f"{number(peak['fire_count'])} détections ce jour-là")

    st.subheader("Détections par mois")
    months = pd.period_range(monthly["month"].min(), monthly["month"].max(), freq="M").astype(str)
    counts = monthly.set_index("month")["fire_count"].reindex(months, fill_value=0)
    st.plotly_chart(bar_chart(counts, "Mois", show_values=len(counts) <= 24), key="monthly")

    st.subheader("Détections par jour")
    days = pd.date_range(daily["day"].min(), daily["day"].max())
    counts = daily.set_index("day")["fire_count"].reindex(days, fill_value=0)
    figure = px.line(x=counts.index, y=counts.values, color_discrete_sequence=[COLOR],
                     labels={"x": "Date", "y": "Détections"})
    figure.update_traces(line_width=2, hovertemplate="%{x|%d/%m/%Y}<br>%{y} détections<extra></extra>")
    figure.update_layout(height=300, hovermode="x", margin={"t": 10, "b": 10})
    figure.update_xaxes(tickformat="%m/%Y")
    figure.update_yaxes(rangemode="tozero")
    st.plotly_chart(figure, key="daily")

    show_cells(cells)


def show_cells(cells):
    st.subheader("Zones les plus touchées")
    top = cells.nlargest(MAP_LIMIT, "fire_count")
    # Une case est repérée par son coin sud-ouest : on place le point au centre.
    top = top.assign(latitude=top["lat_cell"] + 0.5, longitude=top["lon_cell"] + 0.5)
    figure = px.scatter_geo(top, lat="latitude", lon="longitude", size="fire_count", size_max=18,
                            opacity=0.6, color_discrete_sequence=[COLOR],
                            custom_data=["fire_count", "avg_frp"])
    figure.update_traces(marker_line_width=0.5, hovertemplate=(
        "<b>%{customdata[0]} détections</b><br>FRP moyenne %{customdata[1]:.1f} MW<br>"
        "%{lat:.1f}, %{lon:.1f}<extra></extra>"
    ))
    style_map(figure)
    # Pour une archive limitée à un pays, la carte est centrée sur ce pays.
    south, north = top["latitude"].min() - 8, top["latitude"].max() + 8
    west, east = top["longitude"].min() - 12, top["longitude"].max() + 12
    if east - west < 120:
        figure.update_geos(projection_type="mercator", resolution=50,
                           lataxis_range=[max(south, -80), min(north, 80)],
                           lonaxis_range=[max(west, -180), min(east, 180)])
    st.plotly_chart(figure, key="cells")
    if len(cells) > MAP_LIMIT:
        st.caption(f"Seules les {number(MAP_LIMIT)} cases les plus touchées sont affichées.")
    st.caption("Un point représente une case de 1° sur 1°, sa taille le nombre de détections.")


# --------------------------------------------------------------------------
# Onglet « HDFS » : ce qui est stocké
# --------------------------------------------------------------------------
def show_hdfs():
    try:
        summaries = {path: folder_summary(path) for path in HDFS_FOLDERS}
    except requests.RequestException as error:
        hdfs_error(error)
        return
    raw = summaries[f"{DATA_ROOT}/raw/nasa"]
    existing = [summary for summary in summaries.values() if summary]
    raw_size, total_size, files = st.columns(3)
    raw_size.metric("Données brutes", file_size(raw[1]) if raw else "Aucune")
    total_size.metric("Total FireWatch", file_size(sum(size for _, size in existing)))
    files.metric("Fichiers", number(sum(count for count, _ in existing)))
    st.dataframe(
        pd.DataFrame([
            {"Contenu": HDFS_FOLDERS[path], "Dossier HDFS": path,
             "Fichiers": number(summary[0]) if summary else "absent",
             "Taille": file_size(summary[1]) if summary else "absent"}
            for path, summary in summaries.items()
        ]),
        hide_index=True,
    )
    st.caption("Ces fichiers sont aussi visibles dans l'interface HDFS : http://localhost:9870")


st.set_page_config(page_title="FireWatch", page_icon="🔥", layout="wide")
st.title("FireWatch : incendies détectés par satellite")
realtime_tab, history_tab, hdfs_tab = st.tabs(["Temps réel", "Historique", "HDFS"])
with realtime_tab:
    selected = st.selectbox("Période affichée", PERIODS, index=3, width=220)
    show_realtime(PERIODS[selected])
with history_tab:
    show_history()
with hdfs_tab:
    show_hdfs()
