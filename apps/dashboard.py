"""TABLEAU DE BORD : réunit la vue temps réel et la vue batch (Cassandra)."""
from datetime import timedelta
import altair as alt
import pandas as pd
import streamlit as st
from cassandra.cluster import Cluster

st.set_page_config(page_title="Compteurs électriques", page_icon="⚡", layout="wide")
BLUE, GRAY = "#257de0", "#8a8a8a"


@st.cache_resource
def session():
    return Cluster(["cassandra"]).connect("energie")


def query(cql, *params):
    return pd.DataFrame(list(session().execute(cql, params)))


st.title("⚡ Consommation électrique en temps réel")
cities = sorted(query("SELECT DISTINCT city FROM daily_city").get("city", []))
if not cities:
    st.info("La vue batch est vide : lancez serve.py.")
    st.stop()
city = st.selectbox("Ville", cities)


@st.fragment(run_every=5)                      # se rafraîchit toutes les 5 secondes
def live():
    last = query("SELECT city, reading_ts, total_kwh FROM live_city PER PARTITION LIMIT 2")
    if last.empty:
        st.info("En attente des premiers relevés…")
        return
    # Le dernier créneau est encore en train d'arriver : on montre le précédent, complet
    last = last.sort_values("reading_ts").groupby("city").head(1)
    now = last["reading_ts"].max()

    # --- Vue BATCH : consommation habituelle à cette heure ---
    usual = query("SELECT city, hour, usual_kwh FROM city_hour")
    usual_now = usual[usual["hour"] == now.hour]["usual_kwh"].sum()
    total = last["total_kwh"].sum()

    days = [now.date(), now.date() - timedelta(days=1)]
    alerts = pd.concat([query("SELECT * FROM alerts WHERE day = %s", d) for d in days])

    a, b, c = st.columns(3)
    a.metric("Heure simulée", now.strftime("%d/%m/%Y %H:%M"))
    b.metric("Consommation du réseau (30 min)", f"{total:.0f} kWh",
             f"{100 * (total / usual_now - 1):+.1f} % par rapport à l'habitude", delta_color="off")
    c.metric("Alertes (aujourd'hui et hier)", len(alerts))

    left, right = st.columns([2, 1])

    # --- Temps réel comparé à l'habitude, pour la ville choisie ---
    with left:
        st.subheader(f"{city} : 24 dernières heures simulées")
        live_df = query("SELECT reading_ts, total_kwh FROM live_city WHERE city = %s LIMIT 49", city)
        live_df = live_df.iloc[1:]             # sans le créneau incomplet
        live_df["hour"] = live_df["reading_ts"].dt.hour
        live_df = live_df.merge(usual[usual["city"] == city], on="hour")
        lines = pd.concat([
            live_df[["reading_ts", "total_kwh"]].rename(columns={"total_kwh": "kwh"}).assign(serie="Temps réel"),
            live_df[["reading_ts", "usual_kwh"]].rename(columns={"usual_kwh": "kwh"}).assign(serie="Habitude (batch)"),
        ])
        st.altair_chart(alt.Chart(lines).mark_line(strokeWidth=2).encode(
            x=alt.X("reading_ts:T", title=None, axis=alt.Axis(format="%d/%m %H:%M", grid=False, labelOverlap=True)),
            y=alt.Y("kwh:Q", title="kWh par demi-heure"),
            color=alt.Color("serie:N", title=None, legend=alt.Legend(orient="top"),
                            scale=alt.Scale(domain=["Temps réel", "Habitude (batch)"], range=[BLUE, GRAY])),
            strokeDash=alt.StrokeDash("serie:N", legend=None,
                            scale=alt.Scale(domain=["Temps réel", "Habitude (batch)"], range=[[1, 0], [5, 4]])),
            tooltip=[alt.Tooltip("reading_ts:T", title="Heure", format="%d/%m %H:%M"),
                     alt.Tooltip("serie:N", title="Série"), alt.Tooltip("kwh:Q", title="kWh", format=".1f")],
        ).properties(height=300), use_container_width=True)

    with right:
        st.subheader("Par ville, à cet instant")
        st.altair_chart(alt.Chart(last).mark_bar(color=BLUE, cornerRadiusEnd=4, height=18).encode(
            x=alt.X("total_kwh:Q", title="kWh par demi-heure"),
            y=alt.Y("city:N", sort="-x", title=None),
            tooltip=[alt.Tooltip("city:N", title="Ville"), alt.Tooltip("total_kwh:Q", title="kWh", format=".1f")],
        ).properties(height=300), use_container_width=True)

    st.subheader("⚠️ Dernières surconsommations détectées")
    if alerts.empty:
        st.caption("Aucune alerte pour l'instant.")
    else:
        alerts["ratio"] = (alerts["kwh"] / alerts["avg_kwh"]).round(1)
        st.dataframe(alerts.sort_values("reading_ts", ascending=False).head(10)
                     [["reading_ts", "meter_id", "city", "customer_type", "kwh", "avg_kwh", "ratio"]]
                     .rename(columns={"reading_ts": "Heure", "meter_id": "Compteur", "city": "Ville",
                                      "customer_type": "Type", "kwh": "kWh", "avg_kwh": "Moyenne", "ratio": "× la moyenne"}),
                     hide_index=True, use_container_width=True)


live()

# --- Vue BATCH : historique calculé par Spark dans Gold ---
st.subheader(f"{city} : historique par jour (batch)")
daily = query("SELECT day, total_kwh, nb_slots, nb_anomalies FROM daily_city WHERE city = %s", city)
daily = daily[daily["nb_slots"] == 48]        # journées complètes seulement
daily["day"] = pd.to_datetime(daily["day"].astype(str))
st.altair_chart(alt.Chart(daily).mark_line(color=BLUE, strokeWidth=2).encode(
    x=alt.X("day:T", title=None, axis=alt.Axis(format="%d/%m", grid=False)),
    y=alt.Y("total_kwh:Q", title="kWh par jour", scale=alt.Scale(zero=False)),
    tooltip=[alt.Tooltip("day:T", title="Jour", format="%d/%m/%Y"),
             alt.Tooltip("total_kwh:Q", title="kWh", format=".0f"),
             alt.Tooltip("nb_anomalies:Q", title="Anomalies")],
).properties(height=220), use_container_width=True)
