from __future__ import annotations

import io
import json
import logging
import math
import datetime as dt
from concurrent.futures import ThreadPoolExecutor, as_completed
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

LOGGER = logging.getLogger("weather_batch_pipeline")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

BRONZE_PREFIX = "bronze/batch_weather"
SILVER_PREFIX = "silver/batch_weather"
GOLD_PREFIX = "gold/batch_weather"

NOAA_ISD_URL = "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv"
NOAA_HOURLY_TEMPLATE = (
    "https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{station_id}.csv"
)
REQUEST_TIMEOUT = 30
MAX_WORKERS = 8
N_YEARS = 5
RADIUS_KM = 40

CITY_COORDS: Dict[str, Tuple[float, float]] = {
    "Paris": (48.8566, 2.3522),
    "Marseille": (43.2965, 5.3698),
    "Lyon": (45.7640, 4.8357),
    "Strasbourg": (48.5734, 7.7521),
    "Lille": (50.6292, 3.0573),
    "Rennes": (48.1173, -1.6778),
    "Bordeaux": (44.8378, -0.5792),
}

# Valeurs sentinelles NOAA indiquant une donnée manquante
MISSING_SENTINELS = {"9999", "99999", "999999", "+9999", "-9999"}

# Seuils pour les conditions extrêmes (Q4)
EXTREME_TEMP_HIGH_C = 35.0
EXTREME_TEMP_LOW_C = -10.0
EXTREME_WIND_MS = 20.0
EXTREME_PRECIP_MM = 50.0


# ---------------------------------------------------------------------------
# Helpers — géographie
# ---------------------------------------------------------------------------


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2) ** 2
        + math.cos(p1) * math.cos(p2) * math.sin(dlambda / 2) ** 2
    )
    return 2 * R * math.asin(math.sqrt(a))


# ---------------------------------------------------------------------------
# Helpers — parsing NOAA
# ---------------------------------------------------------------------------


def _parse_composite(raw: Any, index: int = 0, scale: float = 1.0) -> float:
    """Extrait la valeur index d'un champ composite NOAA (ex: '015,1,N,0100,9')."""
    if pd.isna(raw):
        return np.nan
    parts = str(raw).split(",")
    if index >= len(parts):
        return np.nan
    val = parts[index].strip().lstrip("+")
    if val in MISSING_SENTINELS or val == "":
        return np.nan
    try:
        return float(val) * scale
    except ValueError:
        return np.nan


def _clean_noaa_records(
    records: List[Dict[str, Any]], city: str, station_id: str
) -> pd.DataFrame:
    """Transforme les records bruts NOAA en DataFrame nettoyé."""
    df_raw = pd.DataFrame(records, dtype=str)

    # Construire d'abord les colonnes issues de Series pour établir l'index,
    # puis assigner les scalaires (city, station_id) sur le DataFrame déjà dimensionné.
    out = pd.DataFrame()
    out["timestamp"] = pd.to_datetime(
        df_raw.get("DATE"), errors="coerce", utc=True
    )
    out["temperature"] = (
        df_raw["TMP"].apply(lambda v: _parse_composite(v, 0, 0.1))
        if "TMP" in df_raw.columns
        else np.nan
    )
    out["pressure"] = (
        df_raw["SLP"].apply(lambda v: _parse_composite(v, 0, 0.1))
        if "SLP" in df_raw.columns
        else np.nan
    )
    out["visibility"] = (
        df_raw["VIS"].apply(lambda v: _parse_composite(v, 0, 1.0))
        if "VIS" in df_raw.columns
        else np.nan
    )
    out["wind_direction"] = (
        df_raw["WND"].apply(lambda v: _parse_composite(v, 0, 1.0))
        if "WND" in df_raw.columns
        else np.nan
    )
    out["wind_speed"] = (
        df_raw["WND"].apply(lambda v: _parse_composite(v, 3, 0.1))
        if "WND" in df_raw.columns
        else np.nan
    )
    out["precipitation"] = (
        df_raw["AA1"].apply(lambda v: _parse_composite(v, 1, 0.1))
        if "AA1" in df_raw.columns
        else np.nan
    )

    # Assigner les scalaires après que le DataFrame ait ses lignes
    out["station_id"] = station_id
    out["city"] = city

    return out.dropna(subset=["timestamp"])


# ---------------------------------------------------------------------------
# Helpers — S3 I/O
# ---------------------------------------------------------------------------


def _upload_json_to_s3(obj: Any, s3_key: str) -> None:
    raw = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
    upload_fileobj(io.BytesIO(raw), s3_key)


def _download_json_from_s3(s3_key: str) -> Any:
    client = get_s3_client()
    bucket = get_bucket()
    obj = client.get_object(Bucket=bucket, Key=s3_key)
    return json.loads(obj["Body"].read().decode("utf-8"))


def _upload_df_as_parquet(df: pd.DataFrame, s3_key: str) -> None:
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    upload_fileobj(buf, s3_key)
    LOGGER.info("Parquet écrit : %s (%d lignes)", s3_key, len(df))


def _read_parquet_from_s3(s3_key: str) -> pd.DataFrame:
    client = get_s3_client()
    bucket = get_bucket()
    obj = client.get_object(Bucket=bucket, Key=s3_key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="weather_batch_pipeline",
    description="Pipeline météo NOAA : bronze (historique 5 ans) → silver → gold (anomalies, corrélations, saisonnier, extrêmes)",
    default_args={
        "owner": "ipssi",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    start_date=dt.datetime(2026, 7, 8, tzinfo=pytz.UTC),
    schedule_interval="@yearly",  # une fois par an (1er janvier à minuit UTC)
    catchup=False,
    tags=["weather", "noaa", "batch", "bronze-silver-gold"],
)
def weather_batch_pipeline() -> None:

    start = EmptyOperator(task_id="start_pipeline")

    # ------------------------------------------------------------------
    # ÉTAPE 1 : Découverte des stations NOAA pour chaque ville
    # ------------------------------------------------------------------

    @task
    def discover_stations(**context: Any) -> List[Dict[str, Any]]:
        """
        Télécharge l'index NOAA ISD-history, sélectionne la station active
        la plus proche de chaque ville française (rayon 40 km).
        Retourne la liste des configs de stations.
        """
        LOGGER.info("Téléchargement de l'index NOAA ISD-history...")
        resp = requests.get(NOAA_ISD_URL, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()

        df = pd.read_csv(io.StringIO(resp.text), dtype=str)
        required = {"CTRY", "USAF", "WBAN", "LAT", "LON", "BEGIN", "END"}
        missing = required - set(df.columns)
        if missing:
            raise KeyError(f"Colonnes absentes dans ISD-history : {missing}")

        france = df[df["CTRY"] == "FR"].copy()
        france["station_id"] = (
            france["USAF"].str.strip() + france["WBAN"].str.strip()
        )
        france["LAT"] = pd.to_numeric(france["LAT"], errors="coerce")
        france["LON"] = pd.to_numeric(france["LON"], errors="coerce")
        france = france.dropna(subset=["LAT", "LON"])

        current_year = dt.date.today().year
        france["begin_year"] = pd.to_numeric(
            france["BEGIN"].str[:4], errors="coerce"
        )
        france["end_year"] = pd.to_numeric(
            france["END"].str[:4], errors="coerce"
        )
        active = france[
            (france["begin_year"] <= current_year - N_YEARS)
            & (france["end_year"] >= current_year - 1)
        ]

        station_configs: List[Dict[str, Any]] = []
        missing_cities: List[str] = []

        for city, (lat, lon) in CITY_COORDS.items():
            active_copy = active.copy()
            active_copy["dist_km"] = active_copy.apply(
                lambda r: _haversine_km(lat, lon, r["LAT"], r["LON"]), axis=1
            )
            candidates = active_copy[
                active_copy["dist_km"] <= RADIUS_KM
            ].sort_values("dist_km")

            if candidates.empty:
                missing_cities.append(city)
                continue

            row = candidates.iloc[0]
            station_configs.append(
                {
                    "city": city,
                    "station_id": str(row["station_id"]),
                    "lat": float(row["LAT"]),
                    "lon": float(row["LON"]),
                    "dist_km": round(float(row["dist_km"]), 2),
                }
            )
            LOGGER.info(
                "Ville %s → station %s (%.1f km)",
                city, row["station_id"], row["dist_km"],
            )

        if missing_cities:
            raise RuntimeError(
                f"Aucune station trouvée pour : {missing_cities}"
            )

        # Stocker le mapping en bronze pour référence
        mapping = {s["station_id"]: s["city"] for s in station_configs}
        _upload_json_to_s3(
            mapping, f"{BRONZE_PREFIX}/stations/mapping.json"
        )
        LOGGER.info("%d stations sélectionnées.", len(station_configs))
        return station_configs

    # ------------------------------------------------------------------
    # ÉTAPE 2 : Téléchargement historique NOAA → bronze  (par ville)
    # ------------------------------------------------------------------

    @task
    def download_station_history(station_info: Dict[str, Any]) -> List[str]:
        """
        Télécharge N_YEARS années de données horaires NOAA pour une station.
        Upload chaque année en bronze S3.
        Retourne la liste des clés S3 créées.
        """
        city = station_info["city"]
        station_id = station_info["station_id"]
        current_year = dt.date.today().year
        years = list(range(current_year - N_YEARS, current_year + 1))

        LOGGER.info(
            "Téléchargement station %s (%s) pour %d années : %s",
            station_id, city, len(years), years,
        )

        def _fetch_year(year: int) -> Tuple[int, Optional[str], Optional[str]]:
            url = NOAA_HOURLY_TEMPLATE.format(year=year, station_id=station_id)
            try:
                resp = requests.get(url, timeout=REQUEST_TIMEOUT)
            except Exception as exc:
                return year, None, f"Erreur réseau : {exc}"

            if resp.status_code == 404:
                return year, None, "404 - données inexistantes"
            if resp.status_code != 200 or not resp.content:
                return year, None, f"HTTP {resp.status_code}"

            try:
                raw_df = pd.read_csv(io.StringIO(resp.text), dtype=str)
                records = raw_df.to_dict(orient="records")
            except Exception as exc:
                return year, None, f"CSV illisible : {exc}"

            envelope = {
                "city": city,
                "station_id": station_id,
                "year": year,
                "records": records,
            }
            s3_key = f"{BRONZE_PREFIX}/{year}/{station_id}.json"
            _upload_json_to_s3(envelope, s3_key)
            return year, s3_key, None

        bronze_keys: List[str] = []
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(_fetch_year, yr): yr for yr in years}
            for future in as_completed(futures):
                year, key, err = future.result()
                if err:
                    LOGGER.warning(
                        "%s année %d ignorée : %s", station_id, year, err
                    )
                else:
                    bronze_keys.append(key)
                    LOGGER.info("Bronze OK : %s", key)

        LOGGER.info(
            "%s : %d/%d années téléchargées.", city, len(bronze_keys), len(years)
        )
        return sorted(bronze_keys)

    # ------------------------------------------------------------------
    # ÉTAPE 3 : Nettoyage bronze → silver
    # ------------------------------------------------------------------

    @task
    def transform_to_silver(
        bronze_key_groups: List[List[str]],
    ) -> List[str]:
        """
        Lit tous les fichiers bronze, nettoie et transforme, écrit les silver
        partitionnés par station/année/mois.
        """
        all_keys = [key for group in bronze_key_groups for key in group]
        LOGGER.info("transform_to_silver : %d fichiers bronze à traiter.", len(all_keys))

        frames: List[pd.DataFrame] = []
        for s3_key in all_keys:
            try:
                envelope = _download_json_from_s3(s3_key)
                city = envelope.get("city", "unknown")
                station_id = envelope.get("station_id", "unknown")
                records = envelope.get("records") or []
                if not records:
                    LOGGER.warning("Bronze vide : %s", s3_key)
                    continue
                df_clean = _clean_noaa_records(records, city, station_id)
                frames.append(df_clean)
                LOGGER.info(
                    "Bronze nettoyé : %s → %d lignes", s3_key, len(df_clean)
                )
            except Exception as exc:
                LOGGER.warning("Erreur bronze %s : %s (ignoré)", s3_key, exc)

        if not frames:
            raise ValueError("Aucune donnée valide extraite du bronze.")

        combined = pd.concat(frames, ignore_index=True)
        combined = combined.dropna(subset=["station_id", "timestamp"])
        combined = combined.groupby(
            ["station_id", "city", "timestamp"], as_index=False
        ).agg(
            {
                "temperature": "mean",
                "pressure": "mean",
                "visibility": "mean",
                "wind_direction": "mean",
                "wind_speed": "mean",
                "precipitation": "mean",
            }
        )

        LOGGER.info(
            "Silver consolidé : %d lignes sur %d stations / %d villes.",
            len(combined),
            combined["station_id"].nunique(),
            combined["city"].nunique(),
        )

        combined["year"] = combined["timestamp"].dt.year
        combined["month"] = combined["timestamp"].dt.month

        silver_keys: List[str] = []
        for (station_id, year, month), group in combined.groupby(
            ["station_id", "year", "month"]
        ):
            key = f"{SILVER_PREFIX}/{station_id}/{int(year)}/{int(month):02d}/data.parquet"
            chunk = group.drop(columns=["year", "month"])
            _upload_df_as_parquet(chunk, key)
            silver_keys.append(key)

        LOGGER.info("transform_to_silver terminé : %d fichiers silver.", len(silver_keys))
        return silver_keys

    # ------------------------------------------------------------------
    # ÉTAPE 4 : Calcul gold — répond aux 4 questions métier
    # ------------------------------------------------------------------

    @task
    def compute_weather_gold(silver_keys: List[str], **context: Any) -> None:
        """
        Charge tout le silver, calcule les 4 métriques métier :
          Q1 — Anomalies météorologiques (z-score mensuel)
          Q2 — Corrélation météo / visibilité
          Q3 — Évolution saisonnière de la température
          Q4 — Jours aux conditions extrêmes
        """
        LOGGER.info(
            "compute_weather_gold : chargement de %d fichiers silver.", len(silver_keys)
        )

        frames: List[pd.DataFrame] = []
        for key in silver_keys:
            try:
                frames.append(_read_parquet_from_s3(key))
            except Exception as exc:
                LOGGER.warning("Impossible de lire %s : %s (ignoré)", key, exc)

        if not frames:
            raise ValueError("Aucune donnée silver disponible pour le gold.")

        df = pd.concat(frames, ignore_index=True)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        df = df.dropna(subset=["timestamp"])
        df["year"] = df["timestamp"].dt.year
        df["month"] = df["timestamp"].dt.month
        df["date"] = df["timestamp"].dt.date

        LOGGER.info(
            "Silver chargé : %d lignes, %d villes, période %d→%d.",
            len(df),
            df["city"].nunique(),
            int(df["year"].min()),
            int(df["year"].max()),
        )

        # ----------------------------------------------------------
        # Q3 — Évolution saisonnière de la température
        # ----------------------------------------------------------
        seasonal = (
            df.groupby(["city", "year", "month"], as_index=False)
            .agg(
                avg_temperature=("temperature", "mean"),
                min_temperature=("temperature", "min"),
                max_temperature=("temperature", "max"),
                record_count=("temperature", "count"),
            )
            .round(2)
        )
        _upload_df_as_parquet(seasonal, f"{GOLD_PREFIX}/seasonal_temperature.parquet")
        LOGGER.info("Gold Q3 seasonal_temperature : %d lignes.", len(seasonal))

        # ----------------------------------------------------------
        # Q1 — Anomalies météorologiques
        #       Z-score mensuel par rapport à la baseline historique.
        #       |z| > 2 → anomalie
        # ----------------------------------------------------------
        baseline = (
            seasonal.groupby(["city", "month"], as_index=False)
            .agg(
                baseline_avg=("avg_temperature", "mean"),
                baseline_std=("avg_temperature", "std"),
            )
        )
        anomalies = seasonal.merge(baseline, on=["city", "month"])
        anomalies["z_score"] = (
            (anomalies["avg_temperature"] - anomalies["baseline_avg"])
            / anomalies["baseline_std"].replace(0, np.nan)
        ).round(3)
        anomalies["is_anomaly"] = anomalies["z_score"].abs() > 2.0
        anomalies["anomaly_type"] = np.where(
            ~anomalies["is_anomaly"],
            "normal",
            np.where(anomalies["z_score"] > 0, "chaleur_anormale", "froid_anormal"),
        )
        _upload_df_as_parquet(anomalies, f"{GOLD_PREFIX}/anomalies.parquet")
        n_anom = int(anomalies["is_anomaly"].sum())
        LOGGER.info(
            "Gold Q1 anomalies : %d lignes, %d anomalies détectées.", len(anomalies), n_anom
        )

        # ----------------------------------------------------------
        # Q2 — Corrélation entre conditions météo et visibilité
        # ----------------------------------------------------------
        features = ["temperature", "pressure", "wind_speed", "precipitation"]
        corr_rows: List[Dict[str, Any]] = []
        for city, group in df.groupby("city"):
            numeric = group[features + ["visibility"]].dropna(
                subset=["visibility"]
            )
            if len(numeric) < 30:
                LOGGER.warning(
                    "%s : trop peu de lignes pour la corrélation visibilité (%d).",
                    city, len(numeric),
                )
                continue
            corr_series = numeric.corr()["visibility"]
            for feat in features:
                corr_rows.append(
                    {
                        "city": city,
                        "feature": feat,
                        "correlation": round(float(corr_series.get(feat, np.nan)), 4),
                    }
                )
        df_corr = pd.DataFrame(corr_rows)
        _upload_df_as_parquet(df_corr, f"{GOLD_PREFIX}/visibility_correlation.parquet")
        LOGGER.info("Gold Q2 visibility_correlation : %d lignes.", len(df_corr))

        # ----------------------------------------------------------
        # Q4 — Jours aux conditions météorologiques extrêmes
        # ----------------------------------------------------------
        daily = (
            df.groupby(["city", "date"], as_index=False)
            .agg(
                max_temperature=("temperature", "max"),
                min_temperature=("temperature", "min"),
                max_wind_speed=("wind_speed", "max"),
                total_precipitation=("precipitation", "sum"),
                avg_visibility=("visibility", "mean"),
            )
            .round(2)
        )
        daily["is_heat_wave"] = daily["max_temperature"] > EXTREME_TEMP_HIGH_C
        daily["is_freeze"] = daily["min_temperature"] < EXTREME_TEMP_LOW_C
        daily["is_storm"] = daily["max_wind_speed"] > EXTREME_WIND_MS
        daily["is_heavy_rain"] = daily["total_precipitation"] > EXTREME_PRECIP_MM
        daily["is_extreme"] = (
            daily["is_heat_wave"]
            | daily["is_freeze"]
            | daily["is_storm"]
            | daily["is_heavy_rain"]
        )
        extreme_days = daily[daily["is_extreme"]].copy()
        _upload_df_as_parquet(extreme_days, f"{GOLD_PREFIX}/extreme_days.parquet")
        _upload_df_as_parquet(daily, f"{GOLD_PREFIX}/daily_weather.parquet")
        LOGGER.info(
            "Gold Q4 extreme_days : %d jours extrêmes sur %d jours total.",
            len(extreme_days), len(daily),
        )

        LOGGER.info("compute_weather_gold terminé avec succès.")

    # ------------------------------------------------------------------
    # ÉTAPE 5 : Finalisation
    # ------------------------------------------------------------------

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def finalize_run(**context: Any) -> None:
        dag_run = context.get("dag_run")
        task_instances: List[TaskInstance] = (
            dag_run.get_task_instances() if dag_run else []
        )
        summary = {ti.task_id: str(ti.state) for ti in task_instances}
        failed = [t for t, s in summary.items() if "fail" in s]
        if failed:
            LOGGER.warning("Tâches en échec : %s", failed)
        else:
            LOGGER.info("Pipeline météo terminé avec succès.")
        LOGGER.info("Résumé : %s", summary)

    # ------------------------------------------------------------------
    # Wiring
    # ------------------------------------------------------------------

    stations = discover_stations()
    bronze_groups = download_station_history.expand(station_info=stations)
    silver_keys = transform_to_silver(bronze_groups)
    gold = compute_weather_gold(silver_keys)
    fin = finalize_run()

    start >> stations
    gold >> fin


weather_dag = weather_batch_pipeline()
