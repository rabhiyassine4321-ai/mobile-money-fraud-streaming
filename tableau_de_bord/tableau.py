"""Tableau de bord : alertes en direct et qualité des règles."""
import os

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine

BASE_URL = os.getenv("BASE_URL", "postgresql://fraude:fraude@localhost:5433/fraude")

# Noms anglais des règles, pour l'affichage
NOM_REGLE = """CASE regle WHEN 'montant_eleve' THEN 'Large amount'
                          WHEN 'rafale' THEN 'Burst'
                          WHEN 'fractionnement' THEN 'Structuring'
                          WHEN 'retrait_rapide' THEN 'Rapid cash-out' END"""

st.set_page_config(page_title="Fraud detection", layout="wide")
st.title("Real-time mobile money fraud detection")
st.caption("Fully synthetic data, refreshed every 5 seconds")


@st.cache_resource
def connexion_base():
    return create_engine(BASE_URL, pool_pre_ping=True)


def lire(requete):
    return pd.read_sql(requete, connexion_base())


@st.fragment(run_every=5)
def afficher():
    totaux = lire("""SELECT (SELECT count(*) FROM transactions) AS transactions,
                            (SELECT count(*) FROM alertes) AS alertes,
                            (SELECT count(DISTINCT client) FROM alertes) AS clients""").iloc[0]
    colonne_transactions, colonne_alertes, colonne_clients = st.columns(3)
    colonne_transactions.metric("Transactions", f"{totaux['transactions']:,}")
    colonne_alertes.metric("Alerts", int(totaux["alertes"]))
    colonne_clients.metric("Flagged customers", int(totaux["clients"]))

    gauche, droite = st.columns(2)
    with gauche:
        st.subheader("Transactions per minute")
        par_minute = lire("""SELECT date_trunc('minute', date_transaction) AS minute,
                                    count(*) AS transactions
                             FROM transactions
                             WHERE date_transaction > now() - interval '1 hour'
                             GROUP BY 1 ORDER BY 1""")
        st.line_chart(par_minute, x="minute", y="transactions",
                      x_label="Time (UTC)", y_label="Transactions")
    with droite:
        st.subheader("Alerts by rule")
        par_regle = lire(f"SELECT {NOM_REGLE} AS regle, count(*) AS alertes FROM alertes GROUP BY 1")
        st.bar_chart(par_regle, x="regle", y="alertes", horizontal=True,
                     x_label="Alerts", y_label="")

    st.subheader("Latest alerts")
    st.dataframe(lire(f"""SELECT date_fin AS "Date", {NOM_REGLE} AS "Rule", client AS "Customer",
                                nombre_transactions AS "Transactions",
                                montant_total AS "Amount (MAD)"
                         FROM alertes ORDER BY date_fin DESC LIMIT 50"""),
                 hide_index=True, width="stretch")

    st.subheader("Rule quality")
    st.caption("Recall: detected frauds out of injected frauds. "
               "Precision: correct alerts out of all alerts.")
    st.dataframe(lire(f"""SELECT {NOM_REGLE} AS "Rule", fraudes AS "Injected frauds",
                                fraudes_detectees AS "Detected", alertes AS "Alerts",
                                rappel_pct AS "Recall (%%)", precision_pct AS "Precision (%%)"
                         FROM performance_regles ORDER BY regle"""),
                 hide_index=True, width="stretch")


afficher()
