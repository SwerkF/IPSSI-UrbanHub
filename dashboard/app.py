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

CITY_COLORS = px.colors.qualitative.Set2

st.set_page_config(
    page_title="CityBike Dashboard",
    page_icon="🚲",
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

st.title("🚲 CityBike — Dashboard temps réel")
st.caption(f"Tranche sélectionnée : **{selected_label}**")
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
