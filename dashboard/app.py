"""Tableau de bord Streamlit : séismes en temps réel (Kafka) et historique (agrégats Spark dans HDFS)."""
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import data

st.set_page_config(page_title="Séismes : temps réel et historique", layout="wide")

COULEURS_CLASSES = {"0. inconnue": "#bbbbbb", "1. < 2,5 (micro)": "#c6dbef", "2. 2,5 - 4,5 (faible)": "#6baed6",
                    "3. 4,5 - 6 (modéré)": "#fd8d3c", "4. 6 - 7 (fort)": "#e6550d", "5. >= 7 (majeur)": "#a50f15"}


@st.cache_data(ttl=300, show_spinner=False)
def gold(nom):
    return data.lire_gold(nom)


@st.cache_data(show_spinner=False)
def plaques():
    return data.limites_plaques()


def carte(points=None, lon="lon", lat="lat", taille=None, couleur=None, survol=None, echelle="YlOrRd",
          hauteur=520, titre_couleur=None, max_taille=18):
    """Carte du monde (projection naturelle) avec les limites des plaques tectoniques."""
    fig = go.Figure()
    lons, lats = plaques()
    if lons:
        fig.add_trace(go.Scattergeo(lon=lons, lat=lats, mode="lines", line=dict(width=0.8, color="#7f7f7f"),
                                    name="limites de plaques", hoverinfo="skip"))
    if points is not None and len(points):
        tailles = None
        if taille is not None:
            v = points[taille].clip(lower=0).fillna(0)
            tailles = 3 + (max_taille - 3) * (v / v.max() if v.max() > 0 else v)
        fig.add_trace(go.Scattergeo(
            lon=points[lon], lat=points[lat], mode="markers", name="séismes",
            text=points[survol] if survol else None, hoverinfo="text" if survol else "lon+lat",
            marker=dict(size=tailles if tailles is not None else 5, opacity=0.75, line=dict(width=0),
                        color=points[couleur] if couleur else "#d62728",
                        colorscale=echelle, showscale=bool(couleur),
                        colorbar=dict(title=titre_couleur or couleur) if couleur else None)))
    fig.update_geos(projection_type="natural earth", showland=True, landcolor="#f2efe9",
                    showocean=True, oceancolor="#e8f1f8", showcountries=True, countrycolor="#cfcfcf")
    fig.update_layout(height=hauteur, margin=dict(l=0, r=0, t=0, b=0), showlegend=False)
    return fig


# ------------------------------------------------------------------------------------- en-tête
st.title("Séismes dans le monde : temps réel et historique")
resume = gold("resume")
if resume.empty:
    st.info("L'historique est en cours de préparation (téléchargement, chargement HDFS puis jobs Spark). "
            "Le temps réel est déjà disponible dans le premier onglet.")
else:
    r = resume.iloc[0]
    c = st.columns(5)
    c[0].metric("Données brutes dans HDFS", f"{r['taille_brute_octets'] / 1e9:.2f} Go")
    c[1].metric("Événements", f"{int(r['evenements']):,}".replace(",", " "))
    c[2].metric("Séismes M >= 4,5", f"{int(r['seismes_m45']):,}".replace(",", " "))
    c[3].metric("Période", f"{str(r['debut'])[:4]} - {str(r['fin'])[:4]}")
    c[4].metric("Magnitude maximale", f"{r['mag_max']:.1f}")

onglets = st.tabs(["Temps réel", "Carte mondiale", "Historique", "Records", "Architecture"])

# ------------------------------------------------------------------------------------- temps réel
with onglets[0]:
    @st.fragment(run_every="20s")
    def temps_reel():
        try:
            df = data.temps_reel()
        except Exception as e:
            st.warning(f"Kafka indisponible : {e}")
            return
        if df.empty:
            st.info("En attente des premiers séismes (producteur puis job streaming)...")
            return
        depuis = datetime.now(timezone.utc) - timedelta(hours=24)
        df = df[df["time"] >= depuis]
        alertes = df[df["is_alert"].fillna(False)]
        c = st.columns(4)
        c[0].metric("Séismes (24 h)", len(df))
        c[1].metric("Magnitude max (24 h)", f"{df['mag'].max():.1f}" if df["mag"].notna().any() else "-")
        c[2].metric("Alertes M >= 4,5 ou tsunami", len(alertes))
        c[3].metric("Dernière mise à jour", df["updated"].max().strftime("%H:%M:%S UTC"))

        df = df.assign(survol=df["place"].fillna("") + "<br>M " + df["mag"].round(1).astype(str)
                       + " - " + df["depth_km"].round(0).astype(str) + " km<br>" + df["time"].dt.strftime("%d/%m %H:%M UTC"))
        st.plotly_chart(carte(df, taille="mag", couleur="depth_km", survol="survol", echelle="Viridis_r",
                              titre_couleur="profondeur (km)"), use_container_width=True)
        gauche, droite = st.columns([3, 2])
        with gauche:
            st.subheader("Alertes")
            st.dataframe(alertes[["time", "mag", "place", "depth_km", "tsunami"]].head(50),
                         hide_index=True, use_container_width=True)
        with droite:
            st.subheader("Magnitudes (24 h)")
            st.plotly_chart(px.histogram(df, x="mag", nbins=40).update_layout(height=320, margin=dict(t=10)),
                            use_container_width=True)
    temps_reel()

# ------------------------------------------------------------------------------------- carte mondiale
with onglets[1]:
    grille = gold("grille")
    if grille.empty:
        st.info("Disponible après le job batch.")
    else:
        forts = st.toggle("Seulement les séismes de magnitude >= 4,5", value=True)
        col = "n_m45" if forts else "n"
        g = grille[grille[col] > 0].assign(log_n=lambda d: np.log10(d[col]))
        g["survol"] = ("lat " + g["lat"].astype(str) + ", lon " + g["lon"].astype(str) + "<br>"
                       + g[col].astype(str) + " séismes, M max " + g["mag_max"].round(1).astype(str))
        st.caption("Nombre de séismes par case de 2° x 2° (échelle logarithmique), sur toute la période. "
                   "Les séismes dessinent les limites des plaques tectoniques.")
        st.plotly_chart(carte(g, taille="log_n", couleur="log_n", survol="survol", titre_couleur="log10(n)",
                              hauteur=600, max_taille=9), use_container_width=True)

# ------------------------------------------------------------------------------------- historique
with onglets[2]:
    par_annee, gr, fit = gold("par_annee"), gold("gutenberg_richter"), gold("gr_ajustement")
    if par_annee.empty:
        st.info("Disponible après le job batch.")
    else:
        a, b = st.columns(2)
        with a:
            st.subheader("Événements par année et classe de magnitude")
            st.plotly_chart(px.bar(par_annee.sort_values(["year", "mag_class"]).astype({"year": str}),
                                   x="year", y="n", color="mag_class", barmode="stack",
                                   color_discrete_map=COULEURS_CLASSES, labels={"n": "événements", "year": ""})
                            .update_traces(offsetgroup="1")   # même groupe => barres vraiment empilées
                            .update_layout(height=420, legend_title="", barmode="stack", bargap=0.15,
                                           xaxis_type="category"), use_container_width=True)
        with b:
            st.subheader("Loi de Gutenberg-Richter")
            # USGS code certaines magnitudes inconnues -9.99 : on les écarte
            gr = gr[gr["mag_bin"] >= -1].sort_values("mag_bin")
            fig = px.scatter(gr, x="mag_bin", y="n_cumul", log_y=True,
                             labels={"mag_bin": "magnitude M", "n_cumul": "nombre de séismes de magnitude >= M"})
            if not fit.empty and pd.notna(fit.iloc[0]["b"]):
                f = fit.iloc[0]
                xs = np.linspace(f["mag_min"], gr["mag_bin"].max(), 50)
                fig.add_trace(go.Scatter(x=xs, y=10 ** (f["a"] - f["b"] * xs), mode="lines",
                                         name=f"ajustement : b = {f['b']:.2f}"))
                st.caption(f"Pente b = {f['b']:.2f} entre M {f['mag_min']} et {f['mag_max']} : chaque "
                           f"magnitude supplémentaire divise le nombre de séismes par environ {10 ** f['b']:.0f}.")
            st.plotly_chart(fig.update_layout(height=400), use_container_width=True)

        a, b = st.columns(2)
        with a:
            st.subheader("Séismes M >= 4,5 par mois")
            mois = gold("par_mois")
            if not mois.empty:
                st.plotly_chart(px.line(mois.sort_values("mois"), x="mois", y="n_m45",
                                        labels={"n_m45": "séismes", "mois": ""})
                                .update_layout(height=360), use_container_width=True)
        with b:
            st.subheader("Profondeur des séismes M >= 4,5")
            prof = gold("profondeur")
            if not prof.empty:
                st.plotly_chart(px.bar(prof.sort_values("mag_class"), x="profondeur_km", y="count", color="mag_class",
                                   color_discrete_map=COULEURS_CLASSES, log_y=True,
                                   labels={"profondeur_km": "profondeur (km, par tranche de 10)", "count": "séismes"})
                            .update_layout(height=360, legend_title=""), use_container_width=True)

        a, b = st.columns(2)
        with a:
            st.subheader("Heure locale : séismes naturels et explosions")
            h, types = gold("heure_locale"), gold("types")
            if not h.empty:
                h = h[h["event_type"].isin(types.sort_values("n", ascending=False)["event_type"].head(4))].copy()
                h["part"] = h["count"] / h.groupby("event_type")["count"].transform("sum") * 100
                st.plotly_chart(px.line(h.sort_values("local_hour"), x="local_hour", y="part", color="event_type",
                                    labels={"local_hour": "heure solaire locale", "part": "% des événements du type"})
                            .update_layout(height=360, legend_title=""), use_container_width=True)
            st.caption("Les séismes naturels se répartissent sur 24 h ; les tirs de carrière (quarry blast) "
                       "et explosions se concentrent aux heures de travail : l'activité humaine se voit dans les données.")
        with b:
            st.subheader("Régions les plus actives (M >= 4,5)")
            reg = gold("regions")
            if not reg.empty:
                reg = reg.sort_values("n_m45", ascending=False).head(20)
                st.plotly_chart(px.bar(reg.sort_values("n_m45"), x="n_m45", y="region", orientation="h",
                                   hover_data=["n", "mag_max"], labels={"n_m45": "séismes M >= 4,5", "region": ""})
                            .update_layout(height=520), use_container_width=True)

        st.subheader("Séismes M >= 6,5 et alertes tsunami")
        ts = gold("tsunami")
        if not ts.empty:
            st.plotly_chart(px.bar(ts, x="year", y=["seismes_m65", "avec_alerte_tsunami"], barmode="group",
                               labels={"value": "séismes", "year": "", "variable": ""})
                        .update_layout(height=320), use_container_width=True)

# ------------------------------------------------------------------------------------- records
with onglets[3]:
    top = gold("top_seismes")
    if top.empty:
        st.info("Disponible après le job batch.")
    else:
        top = top.sort_values("mag", ascending=False)
        top["survol"] = (top["place"].fillna("") + "<br>M " + top["mag"].astype(str) + " - "
                         + top["time"].astype(str).str[:10])
        st.plotly_chart(carte(top, taille="mag", couleur="mag", survol="survol", titre_couleur="magnitude",
                              max_taille=22), use_container_width=True)
        st.dataframe(top.drop(columns="survol"), hide_index=True, use_container_width=True)

# ------------------------------------------------------------------------------------- architecture
with onglets[4]:
    st.markdown("""
**Ingestion historique** : `init.sh` (conteneur `init`) télécharge le catalogue USGS mois par mois (GeoJSON brut)
et les limites des plaques tectoniques dans un volume ; `hdfs-loader` copie ces fichiers bruts dans HDFS (`/datalake/raw`).

**Ingestion temps réel** : `producer` interroge le flux USGS chaque minute et publie chaque séisme dans le topic Kafka
`earthquakes_raw`.

**Traitement Spark** :
- `batch_silver` : GeoJSON brut -> une ligne par séisme normalisée, Parquet partitionné par année (`/datalake/silver/earthquakes`) ;
- `stream_realtime` : Kafka -> HDFS (`raw/realtime`, `silver/realtime`) + topics `earthquakes_enriched` et `earthquakes_alerts` ;
- `batch_gold` : agrégats (par année, par mois, Gutenberg-Richter, profondeur, régions, grille, records) -> `/datalake/gold`.

**Restitution** : ce tableau de bord lit les agrégats gold dans HDFS et les derniers séismes dans Kafka.
""")
