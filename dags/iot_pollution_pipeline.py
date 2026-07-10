from __future__ import annotations

import io
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytz
import requests
from airflow.decorators import dag, task
from airflow.models import TaskInstance
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

from common.garage_storage import (
    get_s3_client,
    get_bucket,
    list_object_keys,
    upload_fileobj,
)

LOGGER = logging.getLogger("iot_pollution_pipeline")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

BRONZE_PREFIX = "bronze/iot_pollution"
SILVER_PREFIX = "silver/iot_pollution"
GOLD_PREFIX = "gold/iot_pollution"

OPENAQ_BASE_URL = os.environ.get("OPENAQ_API_URL", "https://api.openaq.org/v3")
OPENAQ_API_KEY = os.environ.get("OPENAQ_API_KEY", "")
API_TIMEOUT = 30
MAX_LOCATIONS_PER_CITY = 30
FETCH_WINDOW_HOURS = 72  # 72h pour couvrir le délai de publication des capteurs français

TARGET_CITIES: List[str] = [
    "Paris", "Marseille", "Lyon", "Nice",
    "Strasbourg", "Lille", "Rennes", "Bordeaux",
]

# Coordonnées des centres-villes pour la recherche géographique OpenAQ v3
# (lat, lon) — rayon 25 km
CITY_COORDS: Dict[str, Tuple[float, float]] = {
    "Paris":      (48.8566,  2.3522),
    "Marseille":  (43.2965,  5.3698),
    "Lyon":       (45.7640,  4.8357),
    "Nice":       (43.7102,  7.2620),
    "Strasbourg": (48.5734,  7.7521),
    "Lille":      (50.6292,  3.0573),
    "Rennes":     (48.1173, -1.6778),
    "Bordeaux":   (44.8378, -0.5792),
}
CITY_RADIUS_M = 50_000  # 50 km

POLLUTANTS_MAP: Dict[str, str] = {
    "pm25": "pm2.5",
    "pm10": "pm10",
    "o3":   "o3",
    "no2":  "no2",
    "co":   "co",
}

STANDARD_UNITS: Dict[str, str] = {
    "pm25": "µg/m³", "pm10": "µg/m³",
    "o3":   "µg/m³", "no2":  "µg/m³",
    "co":   "mg/m³",
}

OUTLIER_THRESHOLDS: Dict[str, float] = {
    "pm25": 500, "pm10": 600,
    "o3":   300, "no2":  400, "co": 50,
}

GOLD_HISTORY_DAYS = 30  # fenêtre historique pour les métriques gold


# ---------------------------------------------------------------------------
# Helpers — S3 keys
# ---------------------------------------------------------------------------


def _bronze_key(city_slug: str, ts: datetime) -> str:
    return (
        f"{BRONZE_PREFIX}/{city_slug}"
        f"/{ts.strftime('%Y/%m/%d/%H')}/raw.json"
    )


def _silver_key(city_slug: str, ts: datetime) -> str:
    return (
        f"{SILVER_PREFIX}/{city_slug}"
        f"/{ts.strftime('%Y/%m/%d/%H')}/clean.parquet"
    )


def _city_from_silver_key(key: str) -> str:
    return key.split("/")[2]


# ---------------------------------------------------------------------------
# Helpers — OpenAQ API
# ---------------------------------------------------------------------------


def _api_get(endpoint: str, params: Optional[Dict] = None, retries: int = 4) -> Dict:
    url = f"{OPENAQ_BASE_URL.rstrip('/')}/{endpoint.lstrip('/')}"
    _key = (OPENAQ_API_KEY or "").strip()
    headers = {"X-API-Key": _key} if (_key and _key != "your-openaq-api-key") else {}

    for attempt in range(retries):
        try:
            resp = requests.get(url, headers=headers, params=params, timeout=API_TIMEOUT)
            if resp.status_code == 422:
                return {}
            if resp.status_code == 429:
                wait = min(10 * (2 ** attempt), 120)
                LOGGER.warning("Rate limit OpenAQ, attente %ds (tentative %d/%d)", wait, attempt + 1, retries)
                time.sleep(wait)
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt < retries - 1:
                time.sleep(min(2 ** attempt, 30))
            else:
                LOGGER.error("Échec API %s : %s", url, exc)
                return {}
    return {}


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distance en km entre deux points GPS (formule haversine)."""
    import math
    r = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = math.sin(d_lat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _fetch_all_fr_stations() -> List[Dict]:
    """Récupère toutes les stations OpenAQ françaises (iso=FR), paginées."""
    all_locs: List[Dict] = []
    page = 1
    while True:
        data = _api_get("locations", {"iso": "FR", "limit": 100, "page": page})
        results = data.get("results", [])
        if not results:
            break
        # Garder uniquement les champs utiles pour limiter la taille XCom
        for loc in results:
            coords = loc.get("coordinates") or {}
            sensors = [
                {"id": s.get("id"), "param": (s.get("parameter") or {}).get("name", "").lower()}
                for s in loc.get("sensors", [])
            ]
            all_locs.append({
                "name": loc.get("name", "unknown"),
                "lat":  coords.get("latitude"),
                "lon":  coords.get("longitude"),
                "sensors": sensors,
            })
        if len(results) < 100:
            break
        page += 1
        time.sleep(0.4)
    LOGGER.info("Stations FR chargées : %d", len(all_locs))
    return all_locs


def _filter_locations_for_city(city: str, all_fr_locs: List[Dict]) -> List[Dict]:
    """Filtre les stations françaises dans le rayon de la ville."""
    city_coords = CITY_COORDS.get(city)
    if not city_coords:
        LOGGER.warning("Pas de coordonnées pour %s — skip.", city)
        return []
    city_lat, city_lon = city_coords
    radius_km = CITY_RADIUS_M / 1000.0
    nearby = [
        loc for loc in all_fr_locs
        if loc["lat"] is not None and loc["lon"] is not None
        and _haversine_km(city_lat, city_lon, loc["lat"], loc["lon"]) <= radius_km
    ]
    LOGGER.info("%s : %d stations dans rayon %d km.", city, len(nearby), int(radius_km))
    return nearby[:MAX_LOCATIONS_PER_CITY]


def _fetch_measurements(sensor_id: int, date_from: datetime, date_to: datetime) -> List[Dict]:
    data = _api_get(
        f"sensors/{sensor_id}/measurements",
        {
            "datetime_from": date_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "datetime_to":   date_to.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "limit": 1000,
        },
    )
    return data.get("results", [])


# ---------------------------------------------------------------------------
# Helpers — S3 I/O
# ---------------------------------------------------------------------------


def _upload_json(obj: Any, key: str) -> None:
    raw = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
    upload_fileobj(io.BytesIO(raw), key)


def _upload_parquet(df: pd.DataFrame, key: str) -> None:
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), buf, compression="snappy")
    buf.seek(0)
    upload_fileobj(buf, key)
    LOGGER.info("Parquet → %s (%d lignes)", key, len(df))


def _read_parquet(key: str) -> pd.DataFrame:
    client = get_s3_client()
    obj = client.get_object(Bucket=get_bucket(), Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def _read_json_to_df(key: str) -> pd.DataFrame:
    client = get_s3_client()
    obj = client.get_object(Bucket=get_bucket(), Key=key)
    records = json.loads(obj["Body"].read().decode("utf-8"))
    return pd.DataFrame(records)


# ---------------------------------------------------------------------------
# Helpers — Silver cleaning (logic from silver/cleaner.py)
# ---------------------------------------------------------------------------


def _clean_df(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
    df = df.dropna(subset=["timestamp"])
    df = df[df["timestamp"] <= datetime.now(timezone.utc)]

    dedup_cols = ["sensor_id", "timestamp", "pollutant", "city", "location_name"]
    dedup_cols = [c for c in dedup_cols if c in df.columns]
    df = df.drop_duplicates(subset=dedup_cols, keep="first")

    # Standardisation unités CO ppm → mg/m³
    if "unit" in df.columns and "pollutant" in df.columns:
        co_ppm = (df["pollutant"] == "co") & df["unit"].str.lower().str.contains("ppm", na=False)
        df.loc[co_ppm, "value"] = df.loc[co_ppm, "value"] * 1.145
        for pol, unit in STANDARD_UNITS.items():
            df.loc[df["pollutant"] == pol, "unit"] = unit

    df["sensor_id"] = df["sensor_id"].astype(str)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["longitude"] = pd.to_numeric(df.get("longitude"), errors="coerce")
    df["latitude"] = pd.to_numeric(df.get("latitude"), errors="coerce")

    # Filtre géographique : France Métropolitaine uniquement
    # Rejette les stations hors bounding-box (Delhi, Santiago, Pays-Bas, etc.)
    # On accepte aussi les entrées sans coordonnées (NaN) pour ne pas perdre de données valides
    FRANCE_LAT = (41.0, 51.5)
    FRANCE_LON = (-5.5, 10.0)
    has_coords = df["latitude"].notna() & df["longitude"].notna()
    in_france = (
        df["latitude"].between(*FRANCE_LAT)
        & df["longitude"].between(*FRANCE_LON)
    )
    before = len(df)
    df = df[~has_coords | in_france]
    dropped = before - len(df)
    if dropped:
        LOGGER.warning("Filtre France : %d mesures hors Métropole supprimées.", dropped)

    # Outliers
    for pol, max_val in OUTLIER_THRESHOLDS.items():
        mask = (df["pollutant"] == pol) & ((df["value"] > max_val) | (df["value"] < 0))
        df = df[~mask]

    df = df.dropna(subset=["value"])

    # Enrichissement temporel
    df["year"]      = df["timestamp"].dt.year
    df["month"]     = df["timestamp"].dt.month
    df["day"]       = df["timestamp"].dt.day
    df["hour"]      = df["timestamp"].dt.hour
    df["weekday"]   = df["timestamp"].dt.weekday
    df["is_weekend"] = df["weekday"] >= 5
    df["season"] = df["month"].map({
        12: "hiver", 1: "hiver", 2: "hiver",
        3: "printemps", 4: "printemps", 5: "printemps",
        6: "été", 7: "été", 8: "été",
        9: "automne", 10: "automne", 11: "automne",
    })
    df["day_period"] = pd.cut(
        df["hour"],
        bins=[-1, 6, 12, 18, 24],
        labels=["nuit", "matin", "après-midi", "soir"],
    )

    return df.reset_index(drop=True)


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="iot_pollution_pipeline",
    description="Pipeline pollution IoT : OpenAQ → bronze → silver → gold (toutes les heures)",
    default_args={
        "owner": "ipssi",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
    },
    start_date=datetime(2026, 7, 8, tzinfo=pytz.UTC),
    schedule_interval="0 * * * *",  # toutes les heures
    catchup=False,
    max_active_runs=1,
    tags=["iot", "pollution", "openaq", "bronze-silver-gold"],
)
def iot_pollution_pipeline() -> None:

    start = EmptyOperator(task_id="start_pipeline")

    # ------------------------------------------------------------------
    # ÉTAPE 0 : Charger toutes les stations françaises UNE SEULE FOIS
    # (évite 8 × 10 pages d'appels API en parallèle → rate limit)
    # ------------------------------------------------------------------

    @task
    def load_fr_stations() -> List[Dict]:
        """Récupère les ~1000 stations françaises OpenAQ une seule fois."""
        return _fetch_all_fr_stations()

    # ------------------------------------------------------------------
    # ÉTAPE 1 : OpenAQ → bronze  (une instance par ville, en parallèle)
    # ------------------------------------------------------------------

    @task
    def fetch_city_bronze(city_config: Dict[str, str], fr_stations: List[Dict], **context: Any) -> str:
        """
        Filtre les stations françaises pour la ville, fetch les mesures
        des dernières FETCH_WINDOW_HOURS heures. Stocke en bronze S3.
        """
        city: str = city_config["city"]
        city_slug = city.lower().replace(" ", "_")

        date_to   = datetime.now(timezone.utc)
        date_from = date_to - timedelta(hours=FETCH_WINDOW_HOURS)

        LOGGER.info("%s : fetch OpenAQ %s → %s", city, date_from.isoformat(), date_to.isoformat())

        locations = _filter_locations_for_city(city, fr_stations)
        if not locations:
            LOGGER.warning("%s : aucune station dans rayon %d km.", city, CITY_RADIUS_M // 1000)
            return ""

        LOGGER.info("%s : %d stations", city, len(locations))
        rows: List[Dict[str, Any]] = []
        target_api_names = set(POLLUTANTS_MAP.values())

        for loc in locations:
            loc_name = loc.get("name", "unknown")
            lon      = loc.get("lon")
            lat      = loc.get("lat")

            for sensor in loc.get("sensors", []):
                sensor_id  = sensor.get("id")
                param_name = sensor.get("param", "").lower()

                if param_name not in target_api_names:
                    continue
                internal = next(k for k, v in POLLUTANTS_MAP.items() if v == param_name)

                measurements = _fetch_measurements(sensor_id, date_from, date_to)
                time.sleep(0.5)

                for m in measurements:
                    m_param = (m.get("parameter") or {}).get("name", "").lower()
                    if m_param not in target_api_names:
                        continue
                    rows.append({
                        "sensor_id":     str(m.get("sensorsId", sensor_id)),
                        "city":          city,
                        "location_name": loc_name,
                        "longitude":     lon,
                        "latitude":      lat,
                        "pollutant":     internal,
                        "unit":          m.get("unit", ""),
                        "value":         m.get("value"),
                        "timestamp":     (m.get("period") or {}).get("datetimeFrom", {}).get("utc"),
                    })

            time.sleep(0.5)

        LOGGER.info("%s : %d mesures collectées.", city, len(rows))

        bronze_key = _bronze_key(city_slug, date_to)
        _upload_json(rows, bronze_key)
        return bronze_key

    # ------------------------------------------------------------------
    # ÉTAPE 2 : bronze → silver  (une instance par ville, en parallèle)
    # ------------------------------------------------------------------

    @task
    def clean_to_silver(bronze_key: str, **context: Any) -> str:
        """
        Lit le JSON bronze, nettoie, écrit un Parquet silver.
        Retourne la clé silver.
        """
        if not bronze_key:
            LOGGER.warning("Clé bronze vide, pas de silver produit.")
            return ""

        execution_ts: datetime = context["logical_date"]
        city_slug = bronze_key.split("/")[2]

        LOGGER.info("clean_to_silver : %s", bronze_key)

        df_raw = _read_json_to_df(bronze_key)
        if df_raw.empty:
            LOGGER.warning("Bronze vide : %s", bronze_key)
            return ""

        df_clean = _clean_df(df_raw)
        if df_clean.empty:
            LOGGER.warning("Après nettoyage : 0 lignes pour %s", city_slug)
            return ""

        silver_key = _silver_key(city_slug, execution_ts)
        _upload_parquet(df_clean, silver_key)
        LOGGER.info("Silver OK : %s → %d lignes", silver_key, len(df_clean))
        return silver_key

    # ------------------------------------------------------------------
    # ÉTAPE 3 : silver → gold  (unique, répond aux 4 questions métier)
    # ------------------------------------------------------------------

    @task
    def compute_pollution_gold(silver_keys: List[str], **context: Any) -> None:
        """
        Charge les silver des GOLD_HISTORY_DAYS derniers jours depuis S3,
        calcule les 4 métriques gold.

        Q1 — Zones les plus polluées
        Q2 — Variation journalière (par heure)
        Q3 — Polluants dominants par ville
        Q4 — Épisodes de pollution anormale (z-score > 2)
        """
        LOGGER.info("compute_pollution_gold : chargement de tout le silver disponible.")

        all_silver_keys = [k for k in list_object_keys(SILVER_PREFIX + "/") if k.endswith(".parquet")]
        LOGGER.info("Silver disponibles : %d fichiers.", len(all_silver_keys))

        frames: List[pd.DataFrame] = []
        for key in all_silver_keys:
            try:
                frames.append(_read_parquet(key))
            except Exception as exc:
                LOGGER.warning("Impossible de lire %s : %s", key, exc)

        if not frames:
            raise ValueError("Aucune donnée silver pour le gold pollution.")

        df = pd.concat(frames, ignore_index=True)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df.dropna(subset=["timestamp", "value", "pollutant", "city"])

        # Dé-catégoriser pour éviter les problèmes de groupby observed=False
        for col in ["pollutant", "city", "day_period", "season", "location_name", "unit"]:
            if col in df.columns and hasattr(df[col], "cat"):
                df[col] = df[col].astype(str)

        if df.empty:
            raise ValueError("Silver vide après nettoyage — aucune mesure valide disponible.")

        LOGGER.info(
            "Silver chargé : %d lignes, %d villes, %d polluants.",
            len(df), df["city"].nunique(), df["pollutant"].nunique(),
        )

        # ----------------------------------------------------------
        # Q1 — Zones les plus polluées
        # ----------------------------------------------------------
        top_zones = (
            df.groupby(["city", "location_name", "pollutant", "unit"], as_index=False, observed=True)
            .agg(
                avg_value=("value", "mean"),
                max_value=("value", "max"),
                p95_value=("value", lambda x: x.quantile(0.95)),
                count=("value", "count"),
            )
            .round(3)
            .sort_values(["pollutant", "avg_value"], ascending=[True, False])
        )
        _upload_parquet(top_zones, f"{GOLD_PREFIX}/top_zones.parquet")
        LOGGER.info("Gold Q1 top_zones : %d lignes.", len(top_zones))

        # ----------------------------------------------------------
        # Q2 — Variation journalière (par heure de la journée)
        # ----------------------------------------------------------
        if "hour" not in df.columns:
            df["hour"] = df["timestamp"].dt.hour
        daily_variation = (
            df.groupby(["city", "pollutant", "hour"], as_index=False, observed=True)
            .agg(
                avg_value=("value", "mean"),
                std_value=("value", "std"),
                sample_count=("value", "count"),
            )
            .round(3)
            .sort_values(["city", "pollutant", "hour"])
        )
        _upload_parquet(daily_variation, f"{GOLD_PREFIX}/daily_variation.parquet")
        LOGGER.info("Gold Q2 daily_variation : %d lignes.", len(daily_variation))

        # ----------------------------------------------------------
        # Q3 — Polluants dominants par ville
        # ----------------------------------------------------------
        pollutant_ranking = (
            df.groupby(["city", "pollutant", "unit"], as_index=False, observed=True)
            .agg(
                avg_value=("value", "mean"),
                max_value=("value", "max"),
                total_measures=("value", "count"),
            )
            .round(3)
        )
        pollutant_ranking["rank"] = (
            pollutant_ranking.groupby("city", observed=True)["avg_value"]
            .rank(ascending=False, method="dense")
            .astype(int)
        )
        pollutant_ranking = pollutant_ranking.sort_values(["city", "rank"])
        _upload_parquet(pollutant_ranking, f"{GOLD_PREFIX}/pollutant_ranking.parquet")
        LOGGER.info("Gold Q3 pollutant_ranking : %d lignes.", len(pollutant_ranking))

        # ----------------------------------------------------------
        # Q4 — Épisodes de pollution anormale (z-score > 2σ)
        # ----------------------------------------------------------
        baseline = (
            df.groupby(["city", "pollutant"], as_index=False, observed=True)
            .agg(
                avg_baseline=("value", "mean"),
                std_baseline=("value", "std"),
            )
            .round(4)
        )
        df_anom = df.merge(baseline, on=["city", "pollutant"])
        df_anom["z_score"] = (
            (df_anom["value"] - df_anom["avg_baseline"])
            / df_anom["std_baseline"].replace(0, np.nan)
        ).round(3)
        df_anom["is_anomaly"] = df_anom["z_score"].abs() > 2.0
        df_anom["anomaly_type"] = np.where(
            ~df_anom["is_anomaly"], "normal",
            np.where(df_anom["z_score"] > 0, "pic_pollution", "valeur_anormalement_basse"),
        )

        anomaly_episodes = df_anom[df_anom["is_anomaly"]][[
            "city", "location_name", "pollutant", "timestamp",
            "value", "unit", "avg_baseline", "std_baseline", "z_score", "anomaly_type",
        ]].sort_values("z_score", ascending=False).reset_index(drop=True)

        _upload_parquet(anomaly_episodes, f"{GOLD_PREFIX}/anomaly_episodes.parquet")
        LOGGER.info(
            "Gold Q4 anomaly_episodes : %d épisodes anormaux (z > 2σ).", len(anomaly_episodes)
        )
        LOGGER.info("compute_pollution_gold terminé.")

    # ------------------------------------------------------------------
    # ÉTAPE 4 : finalisation
    # ------------------------------------------------------------------

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def finalize_run(**context: Any) -> None:
        dag_run = context.get("dag_run")
        instances: List[TaskInstance] = dag_run.get_task_instances() if dag_run else []
        summary = {ti.task_id: str(ti.state) for ti in instances}
        failed = [t for t, s in summary.items() if "fail" in s]
        if failed:
            LOGGER.warning("Tâches en échec : %s", failed)
        else:
            LOGGER.info("Pipeline IOT pollution terminé avec succès.")

    # ------------------------------------------------------------------
    # Wiring
    # ------------------------------------------------------------------

    city_configs = [{"city": c} for c in TARGET_CITIES]

    fr_stations  = load_fr_stations()
    bronze_keys  = fetch_city_bronze.partial(fr_stations=fr_stations).expand(city_config=city_configs)
    silver_keys  = clean_to_silver.expand(bronze_key=bronze_keys)
    gold         = compute_pollution_gold(silver_keys)
    fin          = finalize_run()

    start >> fr_stations >> bronze_keys
    gold  >> fin


iot_dag = iot_pollution_pipeline()
