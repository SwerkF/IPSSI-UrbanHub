from __future__ import annotations

import io
import os
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

import boto3
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from botocore.config import Config
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

BUCKET = os.environ.get("IPSSI_S3_BUCKET", "ipssi-datalake")
GOLD_PREFIX = "gold/city-bike"
SILVER_PREFIX = "silver/city-bike"
WEATHER_GOLD_PREFIX = "gold/batch_weather"
IOT_GOLD_PREFIX = "gold/iot_pollution"

CITY_COLORS = px.colors.qualitative.Set2

st.set_page_config(
    page_title="UrbanHub Dashboard",
    page_icon="🏙️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------


@st.cache_resource
def get_s3():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["IPSSI_S3_ENDPOINT"],
        aws_access_key_id=os.environ["IPSSI_S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["IPSSI_S3_SECRET_KEY"],
        region_name=os.environ["IPSSI_S3_REGION"],
        config=Config(s3={"addressing_style": "path"}),
    )


def _list_keys(prefix: str) -> List[str]:
    client = get_s3()
    paginator = client.get_paginator("list_objects_v2")
    keys: List[str] = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj.get("Key")
            if key:
                keys.append(key)
    return keys


@st.cache_data(ttl=60)
def read_parquet(key: str) -> pd.DataFrame:
    client = get_s3()
    obj = client.get_object(Bucket=BUCKET, Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


@st.cache_data(ttl=30)
def list_snapshots(metric: str) -> List[str]:
    prefix = f"{GOLD_PREFIX}/{metric}/"
    keys = [k for k in _list_keys(prefix) if k.endswith(".parquet")]
    return sorted(keys, reverse=True)


@st.cache_data(ttl=60)
def load_latest_gold(metric: str, key: Optional[str] = None) -> pd.DataFrame:
    snapshots = list_snapshots(metric)
    if not snapshots:
        return pd.DataFrame()
    target = key or snapshots[0]
    return read_parquet(target)


@st.cache_data(ttl=300)
def load_iot_gold(metric: str) -> pd.DataFrame:
    key = f"{IOT_GOLD_PREFIX}/{metric}.parquet"
    try:
        return read_parquet(key)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=3600)
def load_weather_gold(metric: str) -> pd.DataFrame:
    key = f"{WEATHER_GOLD_PREFIX}/{metric}.parquet"
    try:
        return read_parquet(key)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_silver_all_cities(snapshot_key_prefix: str) -> pd.DataFrame:
    """Charge et concatène tous les silver de la tranche horaire sélectionnée."""
    keys = [k for k in _list_keys(snapshot_key_prefix) if k.endswith(".parquet")]
    if not keys:
        return pd.DataFrame()
    frames = [read_parquet(k) for k in keys]
    return pd.concat(frames, ignore_index=True)


def _snapshot_label(key: str) -> str:
    parts = key.replace(".parquet", "").split("/")
    try:
        year, month, day, hour, minute = parts[-5], parts[-4], parts[-3], parts[-2], parts[-1]
        return f"{day}/{month}/{year} {hour}:{minute}"
    except Exception:
        return key


# ---------------------------------------------------------------------------
# UI helpers
# ---------------------------------------------------------------------------


def _kpi(col, label: str, value: str, delta: Optional[str] = None) -> None:
    with col:
        st.metric(label=label, value=value, delta=delta)


def _no_data() -> None:
    st.info("Aucune donnée disponible pour cette tranche. Lance le DAG Airflow d'abord.", icon="ℹ️")


def _no_weather_data() -> None:
    st.info(
        "Aucune donnée météo disponible. "
        "Lance le DAG **weather_batch_pipeline** depuis l'interface Airflow (http://localhost:8080).",
        icon="🌦️",
    )


# ---------------------------------------------------------------------------
# Page Météo
# ---------------------------------------------------------------------------


def _render_iot_page() -> None:
    df_zones    = load_iot_gold("top_zones")
    df_daily    = load_iot_gold("daily_variation")
    df_ranking  = load_iot_gold("pollutant_ranking")
    df_anomaly  = load_iot_gold("anomaly_episodes")

    if df_zones.empty:
        st.info(
            "Aucune donnée IOT disponible. "
            "Lance le DAG **iot_pollution_pipeline** depuis Airflow (http://localhost:8080) "
            "et ajoute **OPENAQ_API_KEY** dans ton `.env`.",
            icon="🏭",
        )
        return

    cities_available = sorted(df_zones["city"].dropna().unique()) if not df_zones.empty else []
    pollutants_available = sorted(df_zones["pollutant"].dropna().unique()) if not df_zones.empty else []
    nb_anomalies = len(df_anomaly) if not df_anomaly.empty else 0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("🏙️ Villes", str(len(cities_available)))
    c2.metric("☁️ Polluants", str(len(pollutants_available)))
    c3.metric("📍 Stations", str(df_zones["location_name"].nunique()) if not df_zones.empty else "—")
    c4.metric("🚨 Épisodes anormaux", str(nb_anomalies))
    st.divider()

    tab_q1, tab_q2, tab_q3, tab_q4 = st.tabs([
        "📍 Q1 — Zones polluées",
        "🕐 Q2 — Variation journalière",
        "☁️ Q3 — Polluants dominants",
        "🚨 Q4 — Épisodes anormaux",
    ])

    POLLUTANT_LABELS = {
        "pm25": "PM2.5", "pm10": "PM10",
        "o3": "Ozone", "no2": "NO₂", "co": "CO",
    }

    # ---- Q1 : zones les plus polluées ----------------------------------------
    with tab_q1:
        st.markdown("### Zones présentant les niveaux de pollution les plus élevés")
        st.caption("Moyenne sur les 30 derniers jours disponibles.")

        if df_zones.empty:
            st.info("Pas de données.")
        else:
            pol_sel = st.selectbox(
                "Polluant",
                options=pollutants_available,
                format_func=lambda p: POLLUTANT_LABELS.get(p, p),
                key="q1_pol",
            )
            df_z = df_zones[df_zones["pollutant"] == pol_sel].nlargest(20, "avg_value").copy()
            df_z["label"] = df_z["city"] + " — " + df_z["location_name"].fillna("?")
            unit = df_z["unit"].iloc[0] if not df_z.empty else ""

            col1, col2 = st.columns([3, 2])
            with col1:
                fig = px.bar(
                    df_z.sort_values("avg_value"),
                    x="avg_value", y="label",
                    color="city", orientation="h",
                    error_x=df_z.sort_values("avg_value")["p95_value"] - df_z.sort_values("avg_value")["avg_value"],
                    labels={"avg_value": f"Moy. ({unit})", "label": "Station"},
                    title=f"Top 20 stations — {POLLUTANT_LABELS.get(pol_sel, pol_sel)}",
                    color_discrete_sequence=CITY_COLORS,
                    height=500,
                )
                fig.update_layout(yaxis={"categoryorder": "total ascending"}, showlegend=False)
                st.plotly_chart(fig, use_container_width=True)

            with col2:
                st.markdown("#### Par ville")
                city_avg = (
                    df_zones[df_zones["pollutant"] == pol_sel]
                    .groupby("city", as_index=False)["avg_value"].mean().round(2)
                )
                fig2 = px.bar(
                    city_avg.sort_values("avg_value", ascending=False),
                    x="city", y="avg_value",
                    color="avg_value",
                    color_continuous_scale="Reds",
                    labels={"avg_value": f"Moy. ({unit})", "city": "Ville"},
                    text_auto=True,
                )
                fig2.update_layout(height=400, showlegend=False)
                st.plotly_chart(fig2, use_container_width=True)

    # ---- Q2 : variation journalière ------------------------------------------
    with tab_q2:
        st.markdown("### Variation journalière de la pollution")
        st.caption("Concentration moyenne par heure de la journée (UTC).")

        if df_daily.empty:
            st.info("Pas de données.")
        else:
            city_sel = st.multiselect(
                "Villes", cities_available, default=cities_available[:3], key="q2_cities"
            )
            pol_sel2 = st.selectbox(
                "Polluant",
                pollutants_available,
                format_func=lambda p: POLLUTANT_LABELS.get(p, p),
                key="q2_pol",
            )
            df_d = df_daily[
                (df_daily["pollutant"] == pol_sel2) & (df_daily["city"].isin(city_sel))
            ]
            fig = px.line(
                df_d, x="hour", y="avg_value", color="city",
                markers=True,
                labels={"hour": "Heure (UTC)", "avg_value": "Concentration moy.", "city": "Ville"},
                title=f"Profil journalier — {POLLUTANT_LABELS.get(pol_sel2, pol_sel2)}",
                color_discrete_sequence=CITY_COLORS,
            )
            fig.update_layout(height=420)
            st.plotly_chart(fig, use_container_width=True)

            st.markdown("#### Heatmap heure × ville")
            pivot = df_d.pivot_table(index="hour", columns="city", values="avg_value", aggfunc="mean")
            fig2 = px.imshow(
                pivot,
                color_continuous_scale="YlOrRd",
                labels={"x": "Ville", "y": "Heure", "color": "Concentration"},
                title="Heatmap concentration / heure",
                aspect="auto",
            )
            fig2.update_layout(height=400)
            st.plotly_chart(fig2, use_container_width=True)

    # ---- Q3 : polluants dominants --------------------------------------------
    with tab_q3:
        st.markdown("### Polluants dominants par ville")
        st.caption("Classement par concentration moyenne (unités normalisées par polluant).")

        if df_ranking.empty:
            st.info("Pas de données.")
        else:
            col1, col2 = st.columns(2)

            with col1:
                city_r = st.selectbox("Ville", cities_available, key="q3_city")
                df_r = df_ranking[df_ranking["city"] == city_r].copy()
                df_r["pol_label"] = df_r["pollutant"].map(POLLUTANT_LABELS).fillna(df_r["pollutant"])
                fig = px.bar(
                    df_r.sort_values("rank"),
                    x="pol_label", y="avg_value",
                    color="pol_label",
                    text="avg_value",
                    labels={"avg_value": "Conc. moy.", "pol_label": "Polluant"},
                    title=f"Ranking polluants — {city_r}",
                    color_discrete_sequence=px.colors.qualitative.Set1,
                )
                fig.update_traces(texttemplate="%{text:.1f}", textposition="outside")
                fig.update_layout(showlegend=False, height=420)
                st.plotly_chart(fig, use_container_width=True)

            with col2:
                st.markdown("#### Comparaison inter-villes")
                df_all = df_ranking.copy()
                df_all["pol_label"] = df_all["pollutant"].map(POLLUTANT_LABELS).fillna(df_all["pollutant"])
                pol_r = st.selectbox(
                    "Polluant",
                    pollutants_available,
                    format_func=lambda p: POLLUTANT_LABELS.get(p, p),
                    key="q3_pol",
                )
                df_pr = df_all[df_all["pollutant"] == pol_r].sort_values("avg_value", ascending=False)
                fig2 = px.bar(
                    df_pr, x="city", y="avg_value",
                    color="avg_value",
                    color_continuous_scale="Oranges",
                    labels={"avg_value": "Conc. moy.", "city": "Ville"},
                    title=f"{POLLUTANT_LABELS.get(pol_r, pol_r)} — comparaison villes",
                    text_auto=".1f",
                )
                fig2.update_layout(height=420)
                st.plotly_chart(fig2, use_container_width=True)

    # ---- Q4 : épisodes anormaux -----------------------------------------------
    with tab_q4:
        st.markdown("### Épisodes de pollution anormale")
        st.caption("Z-score > 2σ par rapport à la baseline historique (30 jours).")

        if df_anomaly.empty:
            st.success("✅ Aucun épisode anormal détecté sur la période.")
        else:
            city_f = st.multiselect(
                "Villes", cities_available, default=cities_available, key="q4_cities"
            )
            pol_f = st.multiselect(
                "Polluants", pollutants_available,
                default=pollutants_available,
                format_func=lambda p: POLLUTANT_LABELS.get(p, p),
                key="q4_pols",
            )
            df_a = df_anomaly[
                df_anomaly["city"].isin(city_f) & df_anomaly["pollutant"].isin(pol_f)
            ].copy()

            col1, col2 = st.columns([2, 1])

            with col1:
                if not df_a.empty:
                    top_eps = df_a.nlargest(25, "z_score").copy()
                    top_eps["label"] = top_eps["city"] + " / " + top_eps["location_name"].fillna("?")
                    top_eps["pol_label"] = top_eps["pollutant"].map(POLLUTANT_LABELS).fillna(top_eps["pollutant"])
                    fig = px.scatter(
                        top_eps,
                        x="timestamp", y="value",
                        color="city", size="z_score",
                        symbol="pol_label",
                        hover_data=["location_name", "z_score", "avg_baseline"],
                        labels={"value": "Concentration", "timestamp": "Date/Heure"},
                        title="Top épisodes par z-score",
                        color_discrete_sequence=CITY_COLORS,
                    )
                    fig.update_layout(height=450)
                    st.plotly_chart(fig, use_container_width=True)

            with col2:
                cnt = df_a.groupby(["city", "pollutant"], as_index=False).size().rename(columns={"size": "nb"})
                cnt["pol_label"] = cnt["pollutant"].map(POLLUTANT_LABELS).fillna(cnt["pollutant"])
                fig2 = px.bar(
                    cnt, x="city", y="nb", color="pol_label",
                    barmode="stack",
                    labels={"nb": "Nb épisodes", "city": "Ville", "pol_label": "Polluant"},
                    title="Épisodes / ville / polluant",
                    color_discrete_sequence=px.colors.qualitative.Set1,
                )
                fig2.update_layout(height=450)
                st.plotly_chart(fig2, use_container_width=True)

            st.markdown("#### Tableau des épisodes")
            disp = {
                "city": "Ville", "location_name": "Station",
                "pollutant": "Polluant", "timestamp": "Date/Heure",
                "value": "Valeur", "unit": "Unité",
                "z_score": "Z-score", "anomaly_type": "Type",
            }
            avail = [c for c in disp if c in df_a.columns]
            st.dataframe(
                df_a[avail].rename(columns={c: disp[c] for c in avail})
                .sort_values("Z-score", ascending=False)
                .reset_index(drop=True),
                use_container_width=True,
                height=350,
            )


def _render_weather_page() -> None:
    df_seasonal = load_weather_gold("seasonal_temperature")
    df_anomalies = load_weather_gold("anomalies")
    df_corr = load_weather_gold("visibility_correlation")
    df_extreme = load_weather_gold("extreme_days")
    df_daily = load_weather_gold("daily_weather")

    if df_seasonal.empty:
        _no_weather_data()
        return

    # KPIs météo
    years_available = sorted(df_seasonal["year"].unique()) if "year" in df_seasonal.columns else []
    cities_available = sorted(df_seasonal["city"].unique()) if "city" in df_seasonal.columns else []
    nb_anomalies = int(df_anomalies["is_anomaly"].sum()) if not df_anomalies.empty and "is_anomaly" in df_anomalies.columns else 0
    nb_extreme_days = len(df_extreme) if not df_extreme.empty else 0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("📅 Années couvertes", f"{min(years_available)} → {max(years_available)}" if years_available else "—")
    c2.metric("🏙️ Villes", str(len(cities_available)))
    c3.metric("🌡️ Anomalies détectées", str(nb_anomalies))
    c4.metric("⛈️ Jours extrêmes", str(nb_extreme_days))
    st.divider()

    tab_q3, tab_q1, tab_q2, tab_q4 = st.tabs([
        "🌡️ Q3 — Évolution saisonnière",
        "🔴 Q1 — Anomalies",
        "👁️ Q2 — Corrélation visibilité",
        "⛈️ Q4 — Jours extrêmes",
    ])

    # ---- Q3 : évolution saisonnière ----------------------------------------
    with tab_q3:
        st.markdown("### Évolution saisonnière de la température")
        st.caption("Température moyenne mensuelle par ville et par année (source NOAA ISD).")

        if df_seasonal.empty:
            _no_weather_data()
        else:
            city_filter = st.multiselect(
                "Villes",
                options=cities_available,
                default=cities_available,
                key="q3_cities",
            )
            df_s = df_seasonal[df_seasonal["city"].isin(city_filter)].copy()
            df_s["period"] = (
                df_s["year"].astype(str) + "-" + df_s["month"].astype(str).str.zfill(2)
            )
            df_s = df_s.sort_values("period")

            fig = px.line(
                df_s,
                x="period",
                y="avg_temperature",
                color="city",
                facet_col="city",
                facet_col_wrap=3,
                labels={"avg_temperature": "Temp. moy. (°C)", "period": "Mois"},
                title="Température moyenne mensuelle par ville",
                color_discrete_sequence=CITY_COLORS,
                height=600,
            )
            fig.update_xaxes(tickangle=45, nticks=12)
            fig.update_layout(showlegend=False)
            st.plotly_chart(fig, use_container_width=True)

            st.markdown("#### Comparaison inter-annuelle")
            year_sel = st.selectbox(
                "Choisir une année",
                options=sorted(years_available, reverse=True),
                key="q3_year",
            )
            df_yr = df_s[df_s["year"] == year_sel]
            month_names = {1: "Jan", 2: "Fév", 3: "Mar", 4: "Avr", 5: "Mai", 6: "Jun",
                           7: "Jul", 8: "Aoû", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Déc"}
            df_yr = df_yr.copy()
            df_yr["month_name"] = df_yr["month"].map(month_names)
            fig2 = px.line(
                df_yr.sort_values("month"),
                x="month_name",
                y="avg_temperature",
                color="city",
                markers=True,
                error_y=df_yr.sort_values("month")["max_temperature"] - df_yr.sort_values("month")["avg_temperature"],
                error_y_minus=df_yr.sort_values("month")["avg_temperature"] - df_yr.sort_values("month")["min_temperature"],
                labels={"avg_temperature": "Temp. (°C)", "month_name": "Mois"},
                title=f"Profil saisonnier {year_sel} — barres d'erreur min/max",
                color_discrete_sequence=CITY_COLORS,
            )
            st.plotly_chart(fig2, use_container_width=True)

    # ---- Q1 : anomalies -------------------------------------------------------
    with tab_q1:
        st.markdown("### Anomalies météorologiques")
        st.caption(
            "Un mois est considéré **anormal** si sa température moyenne s'écarte de plus de **2σ** "
            "par rapport à la baseline historique du même mois."
        )

        if df_anomalies.empty:
            _no_weather_data()
        else:
            city_filter_a = st.multiselect(
                "Villes",
                options=cities_available,
                default=cities_available,
                key="q1_cities",
            )
            df_a = df_anomalies[df_anomalies["city"].isin(city_filter_a)].copy()

            # Heatmap z-score : lignes = année, colonnes = mois, facette = ville
            month_names_short = {1: "Jan", 2: "Fév", 3: "Mar", 4: "Avr", 5: "Mai",
                                  6: "Jun", 7: "Jul", 8: "Aoû", 9: "Sep", 10: "Oct",
                                  11: "Nov", 12: "Déc"}
            df_a["month_label"] = df_a["month"].map(month_names_short)

            for city in city_filter_a:
                df_city = df_a[df_a["city"] == city]
                if df_city.empty:
                    continue
                pivot = df_city.pivot_table(
                    index="year", columns="month", values="z_score", aggfunc="mean"
                )
                pivot.columns = [month_names_short.get(int(c), str(c)) for c in pivot.columns]
                fig = px.imshow(
                    pivot,
                    color_continuous_scale="RdBu_r",
                    color_continuous_midpoint=0,
                    zmin=-3, zmax=3,
                    labels={"color": "Z-score", "x": "Mois", "y": "Année"},
                    title=f"Anomalies de température — {city}",
                    aspect="auto",
                )
                fig.update_layout(height=300)
                st.plotly_chart(fig, use_container_width=True)

            st.markdown("#### Liste des mois anomaux")
            df_anom_only = df_a[df_a["is_anomaly"]].copy()
            if df_anom_only.empty:
                st.success("Aucune anomalie détectée.")
            else:
                st.dataframe(
                    df_anom_only[["city", "year", "month", "avg_temperature", "baseline_avg", "z_score", "anomaly_type"]]
                    .rename(columns={
                        "city": "Ville", "year": "Année", "month": "Mois",
                        "avg_temperature": "Temp. moy. (°C)", "baseline_avg": "Baseline (°C)",
                        "z_score": "Z-score", "anomaly_type": "Type",
                    })
                    .sort_values("Z-score", key=lambda s: s.abs(), ascending=False)
                    .reset_index(drop=True),
                    use_container_width=True,
                )

    # ---- Q2 : corrélation visibilité ------------------------------------------
    with tab_q2:
        st.markdown("### Corrélation entre conditions météo et visibilité")
        st.caption(
            "Coefficient de corrélation de Pearson entre la visibilité et chaque variable météo, par ville. "
            "Proche de **-1** = forte corrélation négative, **+1** = positive."
        )

        if df_corr.empty:
            _no_weather_data()
        else:
            pivot_corr = df_corr.pivot_table(
                index="city", columns="feature", values="correlation"
            )
            feature_labels = {
                "temperature": "Température",
                "pressure": "Pression",
                "wind_speed": "Vent",
                "precipitation": "Précipitations",
            }
            pivot_corr.columns = [feature_labels.get(c, c) for c in pivot_corr.columns]

            fig = px.imshow(
                pivot_corr,
                color_continuous_scale="RdBu",
                color_continuous_midpoint=0,
                zmin=-1, zmax=1,
                labels={"color": "Corrélation", "x": "Variable", "y": "Ville"},
                title="Matrice de corrélation Météo ↔ Visibilité",
                text_auto=".2f",
                aspect="auto",
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)

            st.markdown("#### Interprétation")
            col1, col2 = st.columns(2)
            with col1:
                if not df_corr.empty:
                    best = df_corr.loc[df_corr["correlation"].abs().idxmax()]
                    direction = "augmente" if best["correlation"] > 0 else "diminue"
                    st.info(
                        f"**Corrélation la plus forte** : dans la ville de **{best['city']}**, "
                        f"quand **{feature_labels.get(best['feature'], best['feature'])}** monte, "
                        f"la visibilité **{direction}** "
                        f"(r = {best['correlation']:.2f})."
                    )
            with col2:
                neg = df_corr[df_corr["correlation"] < -0.3]
                if not neg.empty:
                    st.warning(
                        f"**{len(neg)}** combinaison(s) ville/variable montrent une corrélation "
                        f"négative significative (r < -0.3) avec la visibilité."
                    )

    # ---- Q4 : jours extrêmes --------------------------------------------------
    with tab_q4:
        st.markdown("### Jours aux conditions météorologiques extrêmes")
        st.caption(
            "Seuils : Temp. > 35°C (canicule), Temp. < -10°C (grand froid), "
            "Vent > 20 m/s (tempête), Précipitations > 50 mm/j (pluie extrême)."
        )

        if df_extreme.empty:
            st.success("✅ Aucun jour extrême enregistré dans les données disponibles.")
        else:
            city_filter_e = st.multiselect(
                "Villes",
                options=cities_available,
                default=cities_available,
                key="q4_cities",
            )
            df_e = df_extreme[df_extreme["city"].isin(city_filter_e)].copy()

            col1, col2 = st.columns(2)

            with col1:
                counts = (
                    df_e.assign(
                        canicule=df_e.get("is_heat_wave", False),
                        grand_froid=df_e.get("is_freeze", False),
                        tempête=df_e.get("is_storm", False),
                        pluie_extrême=df_e.get("is_heavy_rain", False),
                    )[["city", "canicule", "grand_froid", "tempête", "pluie_extrême"]]
                    .melt(id_vars="city", var_name="Type", value_name="count")
                    .query("count == True")
                    .groupby(["city", "Type"], as_index=False)
                    .size()
                    .rename(columns={"size": "Nombre de jours"})
                )
                fig = px.bar(
                    counts,
                    x="city",
                    y="Nombre de jours",
                    color="Type",
                    barmode="group",
                    title="Jours extrêmes par ville et type",
                    color_discrete_sequence=["#e74c3c", "#3498db", "#95a5a6", "#9b59b6"],
                )
                st.plotly_chart(fig, use_container_width=True)

            with col2:
                if not df_daily.empty:
                    df_d = df_daily[df_daily["city"].isin(city_filter_e)].copy()
                    df_d["date"] = pd.to_datetime(df_d["date"])
                    df_d["year"] = df_d["date"].dt.year
                    yearly_extreme = (
                        df_d[df_d["is_extreme"]].groupby(["city", "year"]).size().reset_index(name="nb_jours")
                    )
                    fig2 = px.line(
                        yearly_extreme,
                        x="year",
                        y="nb_jours",
                        color="city",
                        markers=True,
                        title="Évolution du nombre de jours extrêmes/an",
                        labels={"nb_jours": "Jours extrêmes", "year": "Année"},
                        color_discrete_sequence=CITY_COLORS,
                    )
                    st.plotly_chart(fig2, use_container_width=True)

            st.markdown("#### Détail des jours extrêmes")
            display_cols = {
                "city": "Ville", "date": "Date",
                "max_temperature": "Temp. max (°C)", "min_temperature": "Temp. min (°C)",
                "max_wind_speed": "Vent max (m/s)", "total_precipitation": "Précip. (mm)",
            }
            available = [c for c in display_cols if c in df_e.columns]
            st.dataframe(
                df_e[available]
                .rename(columns={c: display_cols[c] for c in available})
                .sort_values("Date" if "Date" in df_e.rename(columns=display_cols).columns else available[1], ascending=False)
                .reset_index(drop=True),
                use_container_width=True,
                height=350,
            )


# ---------------------------------------------------------------------------
# Sidebar
# ---------------------------------------------------------------------------

st.sidebar.image(
    "https://upload.wikimedia.org/wikipedia/commons/thumb/8/8e/Nextbike_Logo.svg/320px-Nextbike_Logo.svg.png",
    width=120,
)
st.sidebar.title("🚲 CityBike")
st.sidebar.markdown("---")

snapshots_usage = list_snapshots("usage_by_station")
snapshot_labels = [_snapshot_label(k) for k in snapshots_usage]

selected_label = st.sidebar.selectbox(
    "Tranche de données",
    options=snapshot_labels if snapshot_labels else ["(aucune)"],
    index=0,
)
selected_key = snapshots_usage[snapshot_labels.index(selected_label)] if snapshots_usage else None

if st.sidebar.button("🔄 Rafraîchir", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

auto_refresh = st.sidebar.toggle("Auto-refresh (30s)", value=True)

st.sidebar.markdown("---")
st.sidebar.caption("Les données sont mises à jour toutes les 5 min via Airflow.")

if auto_refresh:
    from streamlit_autorefresh import st_autorefresh
    st_autorefresh(interval=30_000, key="auto_refresh_counter")

# ---------------------------------------------------------------------------
# Charger les données
# ---------------------------------------------------------------------------

df_usage: pd.DataFrame = pd.DataFrame()
df_supply: pd.DataFrame = pd.DataFrame()
df_hourly: pd.DataFrame = pd.DataFrame()
df_geo: pd.DataFrame = pd.DataFrame()
df_critical: pd.DataFrame = pd.DataFrame()
df_silver: pd.DataFrame = pd.DataFrame()

if selected_key:
    base_ts = selected_key.replace("usage_by_station/", "").replace(".parquet", "")
    parts = base_ts.split("/")

    df_usage = load_latest_gold("usage_by_station", selected_key)
    df_supply = load_latest_gold(
        "city_supply",
        selected_key.replace("usage_by_station", "city_supply"),
    )
    df_hourly = load_latest_gold(
        "hourly_usage",
        selected_key.replace("usage_by_station", "hourly_usage"),
    )
    df_geo = load_latest_gold(
        "geo_balance",
        selected_key.replace("usage_by_station", "geo_balance"),
    )
    df_critical = load_latest_gold(
        "critical_stations",
        selected_key.replace("usage_by_station", "critical_stations"),
    )

    if len(parts) >= 5:
        year, month, day, hour, minute = parts[-5], parts[-4], parts[-3], parts[-2], parts[-1]
        silver_prefix = f"{SILVER_PREFIX}/"
        silver_suffix = f"/{year}/{month}/{day}/{hour}/{minute}/stations.parquet"
        silver_keys = [
            k for k in _list_keys(silver_prefix)
            if k.endswith(silver_suffix)
        ]
        if silver_keys:
            frames = [read_parquet(k) for k in silver_keys]
            df_silver = pd.concat(frames, ignore_index=True)

# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------

page = st.sidebar.radio(
    "Module",
    ["🚲 CityBike", "🌦️ Météo", "🏭 Pollution IOT"],
    label_visibility="collapsed",
)

st.sidebar.markdown("---")

if page == "🚲 CityBike":
    st.title("🚲 CityBike — Dashboard temps réel")
    st.caption(f"Tranche sélectionnée : **{selected_label}**")
else:
    st.title("🌦️ Météo — Analyse historique NOAA")
    st.caption("Données NOAA ISD · 5 ans · 7 villes françaises")
st.divider()

# ---------------------------------------------------------------------------
# KPIs globaux
# ---------------------------------------------------------------------------

if not df_usage.empty and not df_geo.empty:
    total_stations = len(df_usage)
    nb_villes = df_usage["city"].nunique() if "city" in df_usage.columns else 0
    total_bikes = int(df_geo["bikes_available"].sum()) if "bikes_available" in df_geo.columns else 0
    total_slots = int(df_geo["free_slots"].sum()) if "free_slots" in df_geo.columns else 0
    avg_load = df_usage["load_factor"].mean() * 100 if "load_factor" in df_usage.columns else 0
    nb_critical = len(df_critical) if not df_critical.empty else 0

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    _kpi(c1, "🏙️ Villes", str(nb_villes))
    _kpi(c2, "📍 Stations", str(total_stations))
    _kpi(c3, "🚲 Vélos disponibles", str(total_bikes))
    _kpi(c4, "🅿️ Slots libres", str(total_slots))
    _kpi(c5, "📊 Charge moyenne", f"{avg_load:.1f}%")
    _kpi(c6, "⚠️ Stations critiques", str(nb_critical))
    st.divider()

# ---------------------------------------------------------------------------
# Tabs
# ---------------------------------------------------------------------------

if page == "🌦️ Météo":
    _render_weather_page()
    st.stop()

if page == "🏭 Pollution IOT":
    _render_iot_page()
    st.stop()

tab_map, tab_usage, tab_supply, tab_critical, tab_temporal = st.tabs(
    ["🗺️ Carte", "📊 Utilisation", "🏙️ Offre par ville", "⚠️ Stations critiques", "📈 Évolution"]
)

# ---- CARTE ----------------------------------------------------------------
with tab_map:
    if df_silver.empty:
        _no_data()
    else:
        df_map = df_silver.dropna(subset=["latitude", "longitude"])
        df_map = df_map.copy()
        df_map["bikes_available"] = pd.to_numeric(df_map["bikes_available"], errors="coerce").fillna(0)
        df_map["free_slots"] = pd.to_numeric(df_map["free_slots"], errors="coerce").fillna(0)
        df_map["capacity"] = df_map["bikes_available"] + df_map["free_slots"]
        df_map["load_pct"] = (
            (df_map["bikes_available"] / df_map["capacity"].replace(0, pd.NA)) * 100
        ).fillna(0).round(1)
        df_map["hover"] = (
            "<b>" + df_map["station_name"].fillna("?") + "</b><br>"
            + "🚲 " + df_map["bikes_available"].astype(int).astype(str) + " vélos<br>"
            + "🅿️ " + df_map["free_slots"].astype(int).astype(str) + " slots libres<br>"
            + "📊 " + df_map["load_pct"].astype(str) + "% chargée"
        )

        city_filter = st.multiselect(
            "Filtrer par ville",
            options=sorted(df_map["city"].dropna().unique()),
            default=sorted(df_map["city"].dropna().unique()),
            key="map_city",
        )
        df_map = df_map[df_map["city"].isin(city_filter)]

        fig = px.scatter_mapbox(
            df_map,
            lat="latitude",
            lon="longitude",
            color="load_pct",
            size="capacity",
            size_max=20,
            color_continuous_scale="RdYlGn_r",
            range_color=[0, 100],
            hover_name="station_name",
            custom_data=["hover"],
            mapbox_style="carto-positron",
            zoom=11,
            height=600,
        )
        fig.update_traces(hovertemplate="%{customdata[0]}<extra></extra>")
        fig.update_layout(margin={"r": 0, "t": 0, "l": 0, "b": 0}, coloraxis_colorbar_title="Charge %")
        st.plotly_chart(fig, use_container_width=True)

# ---- UTILISATION ----------------------------------------------------------
with tab_usage:
    if df_usage.empty:
        _no_data()
    else:
        col_left, col_right = st.columns([2, 1])

        with col_left:
            top_n = st.slider("Top N stations", min_value=5, max_value=50, value=20, key="top_n")
            df_top = df_usage.nlargest(top_n, "load_factor").copy()
            df_top["load_pct"] = (df_top["load_factor"] * 100).round(1)
            df_top["label"] = df_top["station_name"].fillna(df_top["station_id"])

            fig = px.bar(
                df_top.sort_values("load_pct"),
                x="load_pct",
                y="label",
                color="city",
                orientation="h",
                labels={"load_pct": "Taux d'utilisation (%)", "label": "Station"},
                title=f"Top {top_n} stations les plus chargées",
                height=max(400, top_n * 22),
                color_discrete_sequence=CITY_COLORS,
            )
            fig.add_vline(x=80, line_dash="dash", line_color="orange", annotation_text="Seuil 80%")
            fig.add_vline(x=90, line_dash="dash", line_color="red", annotation_text="Critique 90%")
            fig.update_layout(yaxis={"categoryorder": "total ascending"})
            st.plotly_chart(fig, use_container_width=True)

        with col_right:
            st.markdown("### Distribution par ville")
            df_box = df_usage.copy()
            df_box["load_pct"] = (df_box["load_factor"] * 100).round(1)
            fig2 = px.box(
                df_box,
                x="city",
                y="load_pct",
                color="city",
                labels={"load_pct": "Charge (%)", "city": "Ville"},
                color_discrete_sequence=CITY_COLORS,
            )
            fig2.update_layout(showlegend=False, height=450)
            st.plotly_chart(fig2, use_container_width=True)

# ---- OFFRE ----------------------------------------------------------------
with tab_supply:
    if df_supply.empty:
        _no_data()
    else:
        df_sup = df_supply.copy()
        df_sup["avg_bikes_available"] = pd.to_numeric(df_sup.get("avg_bikes_available", 0), errors="coerce").fillna(0).round(1)
        df_sup["avg_free_slots"] = pd.to_numeric(df_sup.get("avg_free_slots", 0), errors="coerce").fillna(0).round(1)

        col1, col2 = st.columns(2)

        with col1:
            fig = go.Figure()
            fig.add_trace(go.Bar(
                name="Vélos disponibles",
                x=df_sup["city"],
                y=df_sup["avg_bikes_available"],
                marker_color="#2ecc71",
            ))
            fig.add_trace(go.Bar(
                name="Slots libres",
                x=df_sup["city"],
                y=df_sup["avg_free_slots"],
                marker_color="#3498db",
            ))
            fig.update_layout(
                barmode="group",
                title="Offre moyenne par ville",
                xaxis_title="Ville",
                yaxis_title="Nombre moyen",
                height=420,
            )
            st.plotly_chart(fig, use_container_width=True)

        with col2:
            if not df_geo.empty:
                df_g = df_geo.copy()
                df_g["taux_occupation"] = (
                    df_g["bikes_available"] / df_g["total_capacity"].replace(0, pd.NA) * 100
                ).fillna(0).round(1)
                fig2 = px.pie(
                    df_g,
                    names="city",
                    values="total_capacity",
                    title="Capacité totale par ville",
                    color_discrete_sequence=CITY_COLORS,
                    hole=0.4,
                )
                st.plotly_chart(fig2, use_container_width=True)

        st.markdown("### Déséquilibres géographiques")
        if not df_geo.empty:
            df_g = df_geo.copy()
            df_g["taux_occupation"] = (
                df_g["bikes_available"] / df_g["total_capacity"].replace(0, pd.NA) * 100
            ).fillna(0).round(1)
            fig3 = px.bar(
                df_g.sort_values("taux_occupation", ascending=False),
                x="city",
                y="taux_occupation",
                color="taux_occupation",
                color_continuous_scale="RdYlGn_r",
                range_color=[0, 100],
                labels={"taux_occupation": "Occupation (%)", "city": "Ville"},
                title="Taux d'occupation global par ville",
                text_auto=True,
            )
            fig3.add_hline(y=80, line_dash="dash", line_color="orange")
            st.plotly_chart(fig3, use_container_width=True)

# ---- CRITIQUES ------------------------------------------------------------
with tab_critical:
    if df_critical.empty:
        st.success("✅ Aucune station critique détectée sur cette tranche.", icon="✅")
    else:
        st.warning(
            f"⚠️ **{len(df_critical)} station(s)** nécessitent un rééquilibrage "
            "(charge > 90% ou < 2 vélos disponibles).",
        )

        city_filter_c = st.multiselect(
            "Filtrer par ville",
            options=sorted(df_critical["city"].dropna().unique()),
            default=sorted(df_critical["city"].dropna().unique()),
            key="critical_city",
        )
        df_c = df_critical[df_critical["city"].isin(city_filter_c)].copy()
        df_c["load_pct"] = (df_c["load_factor"] * 100).round(1)

        col1, col2 = st.columns([3, 2])

        with col1:
            st.dataframe(
                df_c[["city", "station_name", "load_pct"]]
                .rename(columns={
                    "city": "Ville",
                    "station_name": "Station",
                    "load_pct": "Charge (%)",
                })
                .sort_values("Charge (%)", ascending=False)
                .reset_index(drop=True),
                use_container_width=True,
                height=400,
            )

        with col2:
            fig = px.bar(
                df_c.sort_values("load_pct", ascending=True).tail(15),
                x="load_pct",
                y="station_name",
                color="city",
                orientation="h",
                labels={"load_pct": "Charge (%)", "station_name": "Station"},
                title="Stations à rééquilibrer",
                color_discrete_sequence=CITY_COLORS,
            )
            fig.add_vline(x=90, line_dash="dash", line_color="red")
            fig.update_layout(yaxis={"categoryorder": "total ascending"}, height=420)
            st.plotly_chart(fig, use_container_width=True)

# ---- ÉVOLUTION ------------------------------------------------------------
with tab_temporal:
    st.markdown("### Évolution du taux d'utilisation (toutes tranches disponibles)")

    all_usage_keys = list_snapshots("usage_by_station")
    if not all_usage_keys:
        _no_data()
    else:
        max_snapshots = st.slider("Nombre de tranches à charger", 5, min(48, len(all_usage_keys)), 12)
        keys_to_load = all_usage_keys[:max_snapshots]

        with st.spinner("Chargement de l'historique..."):
            frames: List[pd.DataFrame] = []
            for key in keys_to_load:
                try:
                    df_snap = read_parquet(key)
                    parts = key.replace(".parquet", "").split("/")
                    if len(parts) >= 5:
                        year, month, day, hour, minute = parts[-5], parts[-4], parts[-3], parts[-2], parts[-1]
                        snap_ts = pd.Timestamp(
                            int(year), int(month), int(day), int(hour), int(minute), tz="UTC"
                        )
                        df_snap["snapshot_ts"] = snap_ts
                        frames.append(df_snap)
                except Exception:
                    pass

        if not frames:
            _no_data()
        else:
            df_hist = pd.concat(frames, ignore_index=True)
            df_hist["load_pct"] = (df_hist["load_factor"] * 100).round(2)

            df_agg = (
                df_hist.groupby(["snapshot_ts", "city"], as_index=False)["load_pct"]
                .mean()
                .round(1)
            )

            fig = px.line(
                df_agg,
                x="snapshot_ts",
                y="load_pct",
                color="city",
                markers=True,
                labels={"snapshot_ts": "Heure", "load_pct": "Charge moyenne (%)", "city": "Ville"},
                title="Évolution de la charge par ville",
                color_discrete_sequence=CITY_COLORS,
            )
            fig.add_hline(y=80, line_dash="dash", line_color="orange", annotation_text="80%")
            fig.add_hline(y=90, line_dash="dash", line_color="red", annotation_text="90% critique")
            fig.update_layout(height=480)
            st.plotly_chart(fig, use_container_width=True)

            st.markdown("#### Pic d'utilisation par heure")
            df_hist2 = df_hist.copy()
            if not df_hist2.empty:
                df_hist2["hour"] = df_hist2["snapshot_ts"].dt.floor("h")
                df_hourly_agg = (
                    df_hist2.groupby("hour", as_index=False)["load_pct"]
                    .mean()
                    .round(1)
                    .sort_values("hour")
                )
                fig2 = px.area(
                    df_hourly_agg,
                    x="hour",
                    y="load_pct",
                    labels={"hour": "Heure", "load_pct": "Charge moyenne (%)"},
                    title="Charge horaire réseau complet",
                    color_discrete_sequence=["#3498db"],
                )
                fig2.update_layout(height=300)
                st.plotly_chart(fig2, use_container_width=True)
