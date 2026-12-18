"""
Smart Health Streaming – M6 : tableau de bord (Streamlit + PostgreSQL)

Rafraîchi toutes les 5 s, il affiche :
  1) la FRAÎCHEUR des données (dernière mesure reçue par appareil) ;
  2) les COURBES TEMPORELLES (fréquence cardiaque, SpO2, température), anomalies en rouge ;
  3) la LISTE DES ANOMALIES (détecteur M5) et les alertes techniques (nettoyage M4).
Données simulées : une alerte algorithmique n'est pas un diagnostic médical.

Connexion : aucun identifiant dans le code (variables PGHOST, PGUSER, PGDATABASE, PGPASSWORD).
Lancement (sur le Pi) :
    streamlit run stockage/tableau_de_bord.py --server.address 0.0.0.0 --browser.gatherUsageStats false
puis, depuis le PC : http://172.20.10.4:8501
"""
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

MESURES = {"hr": "Fréquence cardiaque (bpm)", "spo2": "SpO2 (%)", "temp": "Température (°C)"}

st.set_page_config(page_title="Smart Health – tableau de bord", layout="wide")
st.title("Smart Health Streaming – tableau de bord")
st.caption("Données simulées (ESP32). Une alerte algorithmique n'est pas un diagnostic médical.")


@st.cache_resource
def connexion():
    return psycopg.connect(autocommit=True)       # identifiants lus dans les variables PG...


def lire(sql, params=None):
    """Exécute une requête SELECT et renvoie un tableau pandas."""
    with connexion().cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


# ------------------------------------------------ réglages (barre de gauche)
appareils = lire("SELECT DISTINCT device_id FROM mesures ORDER BY device_id")["device_id"].tolist()
if not appareils:
    st.warning("Aucune mesure en base : lancer stockage.py et l'ESP32.")
    st.stop()
choix = st.sidebar.multiselect("Appareils", appareils, default=appareils)
periodes = {"5 dernières minutes": 5, "15 dernières minutes": 15, "1 dernière heure": 60, "24 dernières heures": 1440}
fenetre = st.sidebar.selectbox("Période affichée", list(periodes), index=0)


@st.fragment(run_every=5)          # seule cette partie se rafraîchit toutes les 5 s
def page():
    maintenant = datetime.now(timezone.utc)
    debut = maintenant - timedelta(minutes=periodes[fenetre])

    # ---------------- 1) fraîcheur : dernière mesure reçue par appareil
    st.subheader("Fraîcheur des données")
    fraicheur = lire("SELECT device_id, max(insere_le) AS derniere, count(*) AS total "
                     "FROM mesures WHERE device_id = ANY(%s) GROUP BY device_id ORDER BY device_id", (choix,))
    colonnes = st.columns(max(len(fraicheur), 1))
    for col, (_, ligne) in zip(colonnes, fraicheur.iterrows()):
        age = (maintenant - ligne["derniere"]).total_seconds()
        etat = "🟢 à jour" if age < 15 else ("🟠 en retard" if age < 60 else "🔴 plus de données")
        col.metric(ligne["device_id"], f"il y a {age:.0f} s", etat, delta_color="off")
        col.caption(f"{int(ligne['total'])} mesures en base")

    # ---------------- 2) courbes temporelles + anomalies
    st.subheader(f"Courbes temporelles – {fenetre}")
    mes = lire("SELECT device_id, event_id, timestamp_utc AS temps, hr, spo2, temp FROM mesures "
               "WHERE device_id = ANY(%s) AND timestamp_utc >= %s ORDER BY timestamp_utc", (choix, debut))
    if mes.empty:
        st.info("Pas de mesure sur cette période.")
    else:
        signales = lire("SELECT DISTINCT event_id FROM alertes WHERE methode = 'isolation_forest' "
                        "AND device_id = ANY(%s) AND timestamp_utc >= %s", (choix, debut))
        points = mes[mes["event_id"].isin(signales["event_id"])] if not signales.empty else mes.iloc[0:0]
        for col_mesure, titre in MESURES.items():
            courbe = alt.Chart(mes).mark_line().encode(
                x=alt.X("temps:T", title=None),
                y=alt.Y(f"{col_mesure}:Q", title=titre, scale=alt.Scale(zero=False)),
                color=alt.Color("device_id:N", title="appareil"))
            rouges = alt.Chart(points).mark_point(color="red", filled=True, size=50).encode(
                x="temps:T", y=f"{col_mesure}:Q", tooltip=["device_id", "temps", col_mesure])
            st.altair_chart((courbe + rouges).properties(height=180), width="stretch")
        st.caption("🔴 points rouges : mesures signalées comme anomalies par l'Isolation Forest (M5).")

    # ---------------- 3) liste des anomalies et alertes techniques
    gauche, droite = st.columns(2)
    with gauche:
        st.subheader("Liste des anomalies (M5)")
        liste = lire("SELECT alert_ts, device_id, methode, score, "
                     "round((details->'valeurs'->>'heart_rate_bpm')::numeric, 1) AS hr, "
                     "round((details->'valeurs'->>'spo2_pct')::numeric, 1) AS spo2, "
                     "round((details->'valeurs'->>'temperature_c')::numeric, 1) AS temp "
                     "FROM alertes WHERE kind = 'anomaly' AND device_id = ANY(%s) "
                     "ORDER BY alert_ts DESC LIMIT 50", (choix,))
        st.dataframe(liste, hide_index=True, width="stretch")
    with droite:
        st.subheader("Alertes techniques (M4)")
        tech = lire("SELECT alert_ts, device_id, details->>'problems' AS problemes "
                    "FROM alertes WHERE kind = 'technical' ORDER BY alert_ts DESC LIMIT 50")
        st.dataframe(tech, hide_index=True, width="stretch")

    st.caption(f"Mis à jour à {maintenant.strftime('%H:%M:%S')} UTC – rafraîchissement toutes les 5 s.")


page()
