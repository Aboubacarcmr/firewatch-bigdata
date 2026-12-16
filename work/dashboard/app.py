"""Dashboard FireWatch : streamlit run work/dashboard/app.py"""

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

from storage import load_events, load_windows

COLOR = "#e76624"
PERIODS = {"3 heures": 3, "6 heures": 6, "12 heures": 12, "24 heures": 24, "48 heures": 48}
CONFIDENCE = {"low": "Faible", "nominal": "Normale", "high": "Élevée"}
MAP_LIMIT = 3000  # au-delà, la carte devient lente dans le navigateur


def number(value, decimals=0):
    return f"{value:,.{decimals}f}".replace(",", " ").replace(".", ",")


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
    figure.update_geos(projection_type="natural earth", showcountries=True, showland=True,
                       countrycolor="rgba(128,128,128,0.4)", coastlinecolor="rgba(128,128,128,0.6)",
                       landcolor="rgba(128,128,128,0.15)", showframe=False, bgcolor="rgba(0,0,0,0)")
    figure.update_layout(height=480, margin={"l": 0, "r": 0, "t": 0, "b": 0})
    st.plotly_chart(figure, key="map")
    st.caption("La taille d'un point dépend de la puissance du feu (FRP).")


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


def bar_chart(counts, label):
    figure = px.bar(x=list(counts.index), y=counts.values, text=counts.values,
                    color_discrete_sequence=[COLOR], labels={"x": label, "y": "Détections"})
    figure.update_traces(textposition="outside", cliponaxis=False,
                         hovertemplate="%{x} : %{y} détections<extra></extra>")
    figure.update_layout(height=320, bargap=0.25, margin={"t": 25, "b": 10})
    figure.update_xaxes(type="category")
    return figure


@st.fragment(run_every="30s")
def show_dashboard(hours):
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    since = now - pd.Timedelta(hours=hours)
    try:
        events = load_events(since)
        windows = load_windows(since)
    except requests.RequestException as error:
        st.error(f"HDFS ne répond pas ({type(error).__name__}). Vérifier le conteneur namenode.")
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


st.set_page_config(page_title="FireWatch", page_icon="🔥", layout="wide")
st.title("FireWatch : incendies détectés par satellite")
period = st.selectbox("Période affichée", PERIODS, index=3, width=220)
show_dashboard(PERIODS[period])
