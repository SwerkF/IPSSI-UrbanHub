from __future__ import annotations

import io
import json
import logging
import math
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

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
    download_object_to_file,
    list_common_prefixes,
    upload_fileobj,
)
from common.serving_postgres import upsert_gold_metrics

LOGGER = logging.getLogger("citybikes_bronze_silver_gold")

BRONZE_PREFIX = "bronze/city-bike"
SILVER_PREFIX = "silver/city-bike"
GOLD_PREFIX = "gold/city-bike"
API_BASE_URL = "https://api.citybik.es/v2/networks"
API_TIMEOUT_SECONDS = 30

CITY_NETWORKS: Dict[str, str] = {
    "Lyon": "velov",
    "Paris": "velib",
    "Marseille": "le-velo",
    "Strasbourg": "velhop",
    "Lille": "vlille",
    "Bordeaux": "v3-bordeaux",
    "Rennes": "le-velo-star",
}


# ---------------------------------------------------------------------------
# Helpers — clés S3
# ---------------------------------------------------------------------------


def _build_bronze_key(city_name: str, ts: datetime) -> str:
    return (
        f"{BRONZE_PREFIX}/{city_name}"
        f"/{ts.strftime('%Y/%m/%d')}"
        f"/bikes_{ts.strftime('%Y%m%d_%H%M%S')}.json"
    )


def _build_silver_key(city_name: str, execution_ts: datetime) -> str:
    minute_bucket = (execution_ts.minute // 5) * 5
    ts = execution_ts.strftime(f"%Y/%m/%d/%H/{minute_bucket:02d}")
    return f"{SILVER_PREFIX}/{city_name}/{ts}/stations.parquet"


def _build_gold_key(metric_name: str, execution_ts: datetime) -> str:
    minute_bucket = (execution_ts.minute // 5) * 5
    ts = execution_ts.strftime(f"%Y/%m/%d/%H/{minute_bucket:02d}")
    return f"{GOLD_PREFIX}/{metric_name}/{ts}.parquet"


def _city_from_bronze_key(bronze_key: str) -> str:
    """bronze/city-bike/Lyon/2026/07/08/bikes_*.json → Lyon"""
    return bronze_key.split("/")[2]


# ---------------------------------------------------------------------------
# Helpers — parsing JSON API
# ---------------------------------------------------------------------------


def _records_from_api_payload(payload: Any, city_name: str) -> List[Dict[str, Any]]:
    """
    Extrait les stations depuis la réponse brute de l'API CityBikes.
    Format attendu : {"network": {"stations": [...], "location": {...}}}
    """
    if not isinstance(payload, dict):
        raise ValueError(f"Payload inattendu pour {city_name} : {type(payload)}")

    network: Dict[str, Any] = payload.get("network") or {}
    location: Dict[str, Any] = network.get("location") or {}
    stations: List[Any] = network.get("stations") or []

    if not stations:
        raise ValueError(f"Aucune station dans la réponse API pour {city_name}")

    records: List[Dict[str, Any]] = []
    for station in stations:
        if not isinstance(station, dict):
            continue
        extra: Dict[str, Any] = station.get("extra") or {}
        bikes_available = (
            extra.get("slots_available")
            or extra.get("bikes")
            or station.get("free_bikes")
        )
        free_slots = (
            extra.get("free_racks")
            or extra.get("empty_slots")
            or station.get("empty_slots")
        )
        records.append(
            {
                "city": location.get("city") or city_name,
                "country": location.get("country"),
                "station_id": station.get("id"),
                "station_name": station.get("name"),
                "latitude": station.get("latitude"),
                "longitude": station.get("longitude"),
                "bikes_available": bikes_available,
                "free_slots": free_slots,
                "timestamp": station.get("timestamp") or datetime.utcnow().isoformat(),
            }
        )

    return records


# ---------------------------------------------------------------------------
# Helpers — I/O
# ---------------------------------------------------------------------------


def _upload_json(data: Any, s3_key: str) -> None:
    raw = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
    upload_fileobj(io.BytesIO(raw), s3_key)
    LOGGER.info("Bronze écrit : %s (%d octets)", s3_key, len(raw))


def _upload_df_as_parquet(df: pd.DataFrame, s3_key: str) -> None:
    table = pa.Table.from_pandas(df)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    upload_fileobj(buffer, s3_key)
    LOGGER.info("Parquet écrit : %s (%d lignes)", s3_key, len(df))


# ---------------------------------------------------------------------------
# Helpers — gold Parquet -> Postgres
# ---------------------------------------------------------------------------

_GOLD_METRIC_DIMENSIONS = {
    "usage_by_station": "station",
    "city_supply": "city",
    "hourly_usage": "hour",
    "geo_balance": "city",
    "critical_stations": "station",
}


def _safe_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def _clean(value: Any) -> Any:
    return None if value is None or (isinstance(value, float) and math.isnan(value)) else value


def _gold_df_to_rows(
    metric_name: str, df: pd.DataFrame, execution_ts: datetime
) -> List[Dict[str, Any]]:
    dimension = _GOLD_METRIC_DIMENSIONS[metric_name]
    payload_cols = [c for c in df.columns if c not in ("city", "station_id", "station_name", "hour")]

    rows: List[Dict[str, Any]] = []
    for _, r in df.iterrows():
        payload = {col: _safe_float(r[col]) for col in payload_cols}

        if dimension == "station":
            city = _clean(r.get("city"))
            station_id = _clean(r.get("station_id"))
            rows.append(
                {
                    "metric_name": metric_name,
                    "dimension_key": f"{city}:{station_id}",
                    "city": city,
                    "station_id": str(station_id) if station_id is not None else None,
                    "station_name": _clean(r.get("station_name")),
                    "metric_hour": None,
                    "payload": payload,
                    "execution_ts": execution_ts,
                }
            )
        elif dimension == "city":
            city = _clean(r.get("city"))
            rows.append(
                {
                    "metric_name": metric_name,
                    "dimension_key": str(city),
                    "city": city,
                    "station_id": None,
                    "station_name": None,
                    "metric_hour": None,
                    "payload": payload,
                    "execution_ts": execution_ts,
                }
            )
        elif dimension == "hour":
            hour = r["hour"]
            hour_dt = hour.to_pydatetime() if hasattr(hour, "to_pydatetime") else hour
            rows.append(
                {
                    "metric_name": metric_name,
                    "dimension_key": hour_dt.isoformat(),
                    "city": None,
                    "station_id": None,
                    "station_name": None,
                    "metric_hour": hour_dt,
                    "payload": payload,
                    "execution_ts": execution_ts,
                }
            )

    return rows


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="citybikes_bronze_silver_gold",
    description="Fetch API → bronze → silver (parallèle par ville) → gold",
    default_args={
        "owner": "ipssi",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=datetime(2026, 7, 8, tzinfo=pytz.UTC),
    schedule_interval="*/5 * * * *",
    catchup=False,
    tags=["citybikes", "bronze-silver-gold"],
)
def citybikes_pipeline() -> None:

    start = EmptyOperator(task_id="start_pipeline")

    # ------------------------------------------------------------------
    # ÉTAPE 1 : fetch API → bronze  (une instance par ville, en parallèle)
    # ------------------------------------------------------------------

    @task
    def fetch_city_to_bronze(city_config: Dict[str, str], **context: Any) -> str:
        """
        Appelle l'API CityBikes pour une ville, upload le JSON brut dans le bronze S3.
        Retourne la clé S3 du fichier bronze créé.
        """
        city_name: str = city_config["city"]
        network_id: str = city_config["network_id"]
        execution_ts: datetime = context["logical_date"]

        LOGGER.info(
            "Début fetch_city_to_bronze : %s (network=%s, ts=%s)",
            city_name, network_id, execution_ts.isoformat(),
        )

        url = f"{API_BASE_URL}/{network_id}"
        try:
            response = requests.get(url, timeout=API_TIMEOUT_SECONDS)
            response.raise_for_status()
            payload = response.json()
        except requests.RequestException as exc:
            LOGGER.exception("Erreur HTTP pour %s : %s", city_name, exc)
            raise

        station_count = len((payload.get("network") or {}).get("stations") or [])
        LOGGER.info("%s : %d stations récupérées depuis l'API", city_name, station_count)

        bronze_key = _build_bronze_key(city_name, execution_ts)
        _upload_json(payload, bronze_key)

        return bronze_key

    # ------------------------------------------------------------------
    # ÉTAPE 2 : bronze → silver  (une instance par clé bronze, en parallèle)
    # ------------------------------------------------------------------

    @task
    def bronze_to_silver(bronze_key: str, **context: Any) -> str:
        """
        Lit le JSON bronze depuis S3, extrait les champs stations, écrit un Parquet silver.
        Retourne la clé S3 du fichier silver créé.
        """
        execution_ts: datetime = context["logical_date"]
        city_name = _city_from_bronze_key(bronze_key)

        LOGGER.info(
            "Début bronze_to_silver : %s (bronze=%s)", city_name, bronze_key
        )

        try:
            tmp_path = f"/tmp/bronze_{city_name}.json"
            download_object_to_file(bronze_key, tmp_path)

            with open(tmp_path, "r", encoding="utf-8") as fp:
                payload = json.load(fp)

            records = _records_from_api_payload(payload, city_name)
            LOGGER.info("%s : %d stations extraites du bronze", city_name, len(records))

            df = pd.DataFrame.from_records(records)
            df["bikes_available"] = pd.to_numeric(
                df["bikes_available"], errors="coerce"
            ).fillna(0)
            df["free_slots"] = pd.to_numeric(
                df["free_slots"], errors="coerce"
            ).fillna(0)
            df["timestamp"] = pd.to_datetime(
                df["timestamp"], errors="coerce", utc=True
            ).fillna(pd.Timestamp.utcnow())

            silver_key = _build_silver_key(city_name, execution_ts)
            _upload_df_as_parquet(df, silver_key)

            LOGGER.info("bronze_to_silver OK : %s → %s", city_name, silver_key)
            return silver_key

        except Exception as exc:
            LOGGER.exception("Erreur bronze_to_silver [%s] : %s", city_name, exc)
            raise

    # ------------------------------------------------------------------
    # ÉTAPE 3 : silver → gold  (unique, agrège toutes les villes)
    # ------------------------------------------------------------------

    @task
    def compute_gold_metrics(silver_keys: List[str], **context: Any) -> None:
        execution_ts: datetime = context["logical_date"]
        LOGGER.info(
            "Début compute_gold_metrics pour %s (%d fichiers silver)",
            execution_ts.isoformat(), len(silver_keys),
        )

        try:
            dfs: List[pd.DataFrame] = []
            for key in silver_keys:
                tmp = f"/tmp/silver_{key.replace('/', '_')}"
                download_object_to_file(key, tmp)
                dfs.append(pd.read_parquet(tmp))
                LOGGER.info("Silver chargé : %s", key)

            df = pd.concat(dfs, ignore_index=True)
            LOGGER.info("Silver consolidé : %d lignes, %d colonnes", *df.shape)

            df["bikes_available"] = pd.to_numeric(
                df["bikes_available"], errors="coerce"
            ).fillna(0)
            df["free_slots"] = pd.to_numeric(
                df["free_slots"], errors="coerce"
            ).fillna(0)
            df["capacity"] = df["bikes_available"] + df["free_slots"]
            df["load_factor"] = (
                df["bikes_available"] / df["capacity"].replace(0, pd.NA)
            ).fillna(0)

            # 1. Utilisation par station
            usage_by_station = (
                df.groupby(["city", "station_id", "station_name"], as_index=False)[
                    "load_factor"
                ]
                .mean()
                .sort_values("load_factor", ascending=False)
            )
            _upload_df_as_parquet(
                usage_by_station, _build_gold_key("usage_by_station", execution_ts)
            )

            # 2. Offre moyenne par ville
            city_supply = (
                df.groupby("city", as_index=False)[["bikes_available", "free_slots"]]
                .mean()
                .rename(columns={
                    "bikes_available": "avg_bikes_available",
                    "free_slots": "avg_free_slots",
                })
            )
            _upload_df_as_parquet(
                city_supply, _build_gold_key("city_supply", execution_ts)
            )

            # 3. Pics horaires
            df["hour"] = pd.to_datetime(
                df["timestamp"], errors="coerce", utc=True
            ).dt.floor("h")
            hourly_usage = (
                df.groupby("hour", as_index=False)["load_factor"]
                .mean()
                .sort_values("load_factor", ascending=False)
            )
            _upload_df_as_parquet(
                hourly_usage, _build_gold_key("hourly_usage", execution_ts)
            )

            # 4. Équilibre géographique
            geo_balance = (
                df.groupby("city", as_index=False)[["bikes_available", "free_slots"]]
                .sum()
                .assign(
                    total_capacity=lambda frame: frame["bikes_available"]
                    + frame["free_slots"]
                )
            )
            _upload_df_as_parquet(
                geo_balance, _build_gold_key("geo_balance", execution_ts)
            )

            # 5. Stations critiques (> 90% chargées ou < 2 vélos)
            critical_stations = (
                df[(df["load_factor"] > 0.9) | (df["bikes_available"] < 2)]
                .groupby(["city", "station_id", "station_name"], as_index=False)[
                    "load_factor"
                ]
                .mean()
                .sort_values("load_factor", ascending=False)
            )
            _upload_df_as_parquet(
                critical_stations, _build_gold_key("critical_stations", execution_ts)
            )

            LOGGER.info(
                "compute_gold_metrics terminé : usage=%d, supply=%d, critical=%d",
                len(usage_by_station), len(city_supply), len(critical_stations),
            )

        except Exception as exc:
            LOGGER.exception("Erreur compute_gold_metrics : %s", exc)
            raise

    # ------------------------------------------------------------------
    # ÉTAPE 4 : gold -> Postgres serving
    # ------------------------------------------------------------------

    @task
    def gold_to_postgres(**context: Any) -> None:
        execution_ts: datetime = context["logical_date"]
        LOGGER.info("Début gold_to_postgres pour %s", execution_ts.isoformat())

        rows: List[Dict[str, Any]] = []
        for metric_name in _GOLD_METRIC_DIMENSIONS:
            gold_key = _build_gold_key(metric_name, execution_ts)
            tmp = f"/tmp/gold_{metric_name}.parquet"
            try:
                download_object_to_file(gold_key, tmp)
            except Exception as exc:
                LOGGER.warning(
                    "Gold introuvable pour %s (%s) : %s — ignoré", metric_name, gold_key, exc
                )
                continue

            df = pd.read_parquet(tmp)
            rows.extend(_gold_df_to_rows(metric_name, df, execution_ts))

        upsert_gold_metrics(rows)
        LOGGER.info("gold_to_postgres terminé : %d ligne(s) upsertées", len(rows))

    # ------------------------------------------------------------------
    # ÉTAPE 5 : finalisation (s'exécute même si des villes ont échoué)
    # ------------------------------------------------------------------

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def finalize_run(**context: Any) -> None:
        dag_run = context.get("dag_run")
        task_instances: List[TaskInstance] = (
            dag_run.get_task_instances() if dag_run else []
        )
        summary = {ti.task_id: str(ti.state) for ti in task_instances}
        failed = [tid for tid, state in summary.items() if state in ("failed", "upstream_failed")]
        if failed:
            LOGGER.warning("Tâches en échec : %s", failed)
        else:
            LOGGER.info("Pipeline terminé avec succès.")
        LOGGER.info("Résumé : %s", summary)

    # ------------------------------------------------------------------
    # Wiring
    # ------------------------------------------------------------------

    city_configs = [
        {"city": city, "network_id": network_id}
        for city, network_id in CITY_NETWORKS.items()
    ]

    bronze_keys = fetch_city_to_bronze.expand(city_config=city_configs)
    silver_keys = bronze_to_silver.expand(bronze_key=bronze_keys)
    gold = compute_gold_metrics(silver_keys)
    pg = gold_to_postgres()
    fin = finalize_run()

    start >> bronze_keys
    gold >> pg >> fin


citybikes_dag = citybikes_pipeline()
