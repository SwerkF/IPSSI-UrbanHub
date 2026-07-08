from __future__ import annotations

import io
import json
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.decorators import dag, task
from airflow.models import TaskInstance
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

from common.garage_storage import (
    download_object_to_file,
    list_common_prefixes,
    list_object_keys,
    upload_fileobj,
)

LOGGER = logging.getLogger("citybikes_bronze_silver_gold")

BRONZE_PREFIX = "bronze"
SILVER_PREFIX = "silver"
GOLD_PREFIX = "gold"
CITY_BIKES_BRONZE_PREFIX = f"{BRONZE_PREFIX}/city-bike/"


# ---------------------------------------------------------------------------
# Helpers S3 keys
# ---------------------------------------------------------------------------


def _build_silver_key(city_name: str, execution_ts: datetime) -> str:
    # Bucket de 5 minutes : 00, 05, 10, ..., 55
    minute_bucket = (execution_ts.minute // 5) * 5
    ts = execution_ts.strftime(f"%Y/%m/%d/%H/{minute_bucket:02d}")
    return f"{SILVER_PREFIX}/city-bike/{city_name}/{ts}/stations.parquet"


def _build_gold_key(metric_name: str, execution_ts: datetime) -> str:
    minute_bucket = (execution_ts.minute // 5) * 5
    ts = execution_ts.strftime(f"%Y/%m/%d/%H/{minute_bucket:02d}")
    return f"{GOLD_PREFIX}/city-bike/{metric_name}/{ts}.parquet"


# ---------------------------------------------------------------------------
# Helpers données
# ---------------------------------------------------------------------------


def _extract_city_from_prefix(city_prefix: str) -> str:
    return city_prefix.rstrip("/").split("/")[-1]


def _latest_json_key_for_city(city_prefix: str) -> str:
    keys = list_object_keys(city_prefix)
    json_keys = [k for k in keys if k.endswith(".json")]
    if not json_keys:
        raise ValueError(f"Aucun JSON trouvé dans {city_prefix}")
    latest = sorted(json_keys)[-1]
    LOGGER.info("Dernier JSON pour %s : %s", city_prefix, latest)
    return latest


def _resolve_stations_and_meta(
    payload: Any,
) -> tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Résout la liste de stations selon le format JSON du cron.

    Formats supportés :
      - Liste brute       : [{station}, ...]
      - Format API        : {"network": {"location": {...}, "stations": [...]}}
      - Enveloppe simple  : {"stations": [...], ...}
    """
    if isinstance(payload, list):
        return payload, {}

    if not isinstance(payload, dict):
        return [], {}

    if "network" in payload:
        network = payload["network"]
        if isinstance(network, dict):
            return network.get("stations") or [], network.get("location") or {}
        if isinstance(network, list):
            return network, {}

    if "stations" in payload:
        return payload.get("stations") or [], payload

    return [], {}


def _records_from_bronze_payload(payload: Any, city_name: str) -> List[Dict[str, Any]]:
    stations, meta = _resolve_stations_and_meta(payload)
    city_info: Dict[str, Any] = meta if isinstance(meta, dict) else {}

    updated_fallback = (
        city_info.get("updated")
        or (payload.get("updated") if isinstance(payload, dict) else None)
        or datetime.utcnow().isoformat()
    )

    records: List[Dict[str, Any]] = []
    for station in stations:
        if not isinstance(station, dict):
            continue
        extra = station.get("extra") or {}
        bikes_available = (
            extra.get("slots_available")
            or extra.get("bikes")
            or station.get("free_bikes")
            or station.get("bikes_available")
        )
        free_slots = (
            extra.get("free_racks")
            or extra.get("empty_slots")
            or station.get("empty_slots")
            or station.get("free_slots")
        )
        records.append(
            {
                "city": city_info.get("city") or station.get("city") or city_name,
                "country": city_info.get("country") or station.get("country"),
                "station_id": station.get("id") or station.get("station_id"),
                "station_name": station.get("name") or station.get("station_name"),
                "latitude": station.get("latitude"),
                "longitude": station.get("longitude"),
                "bikes_available": bikes_available,
                "free_slots": free_slots,
                "timestamp": station.get("timestamp") or updated_fallback,
            }
        )

    return records


def _upload_df_as_parquet(df: pd.DataFrame, s3_key: str) -> None:
    table = pa.Table.from_pandas(df)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    upload_fileobj(buffer, s3_key)
    LOGGER.info("Écrit S3 : %s (%d lignes)", s3_key, len(df))


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------


@dag(
    dag_id="citybikes_bronze_silver_gold",
    description="Pipeline bronze → silver (par ville en parallèle) → gold",
    default_args={
        "owner": "ipssi",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    start_date=datetime(2026, 7, 8),
    schedule_interval="*/5 * * * *",
    catchup=False,
    tags=["citybikes", "bronze-silver-gold"],
)
def citybikes_pipeline() -> None:

    start = EmptyOperator(task_id="start_pipeline")

    @task
    def check_bronze_ready(**context: Any) -> List[str]:
        execution_ts: datetime = context["logical_date"]
        LOGGER.info("Début check_bronze_ready pour %s", execution_ts.isoformat())
        try:
            city_prefixes = list_common_prefixes(CITY_BIKES_BRONZE_PREFIX)
            if not city_prefixes:
                raise ValueError(
                    f"Aucune ville trouvée sous {CITY_BIKES_BRONZE_PREFIX}. "
                    "Vérifie que le cron dépose bien des JSON dans le bronze."
                )

            missing = [
                prefix
                for prefix in city_prefixes
                if not any(k.endswith(".json") for k in list_object_keys(prefix))
            ]
            if missing:
                raise ValueError(f"Aucun JSON trouvé pour : {missing}")

            LOGGER.info(
                "Bronze OK : %d villes prêtes -> %s",
                len(city_prefixes),
                [_extract_city_from_prefix(p) for p in city_prefixes],
            )
            return city_prefixes
        except Exception as exc:
            LOGGER.exception("Erreur dans check_bronze_ready : %s", exc)
            raise

    @task
    def bronze_city_to_silver(city_prefix: str, **context: Any) -> str:
        execution_ts: datetime = context["logical_date"]
        city_name = _extract_city_from_prefix(city_prefix)
        LOGGER.info(
            "Début bronze_city_to_silver pour %s (%s)",
            city_name,
            execution_ts.isoformat(),
        )
        try:
            bronze_key = _latest_json_key_for_city(city_prefix)
            tmp_bronze = f"/tmp/bronze_{city_name}.json"

            LOGGER.info("Téléchargement %s -> %s", bronze_key, tmp_bronze)
            download_object_to_file(bronze_key, tmp_bronze)

            with open(tmp_bronze, "r", encoding="utf-8") as fp:
                payload = json.load(fp)

            records = _records_from_bronze_payload(payload, city_name)
            if not records:
                raise ValueError(f"Aucune station extraite pour {city_name}")

            LOGGER.info("Ville %s : %d stations extraites", city_name, len(records))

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

            LOGGER.info(
                "bronze_city_to_silver OK : %s -> %s", city_name, silver_key
            )
            return silver_key

        except Exception as exc:
            LOGGER.exception(
                "Erreur dans bronze_city_to_silver [%s] : %s", city_name, exc
            )
            raise

    @task
    def compute_gold_metrics(silver_keys: List[str], **context: Any) -> None:
        execution_ts: datetime = context["logical_date"]
        LOGGER.info(
            "Début compute_gold_metrics pour %s (%d fichiers silver)",
            execution_ts.isoformat(),
            len(silver_keys),
        )
        try:
            dfs: List[pd.DataFrame] = []
            for key in silver_keys:
                tmp = f"/tmp/silver_{key.replace('/', '_')}"
                download_object_to_file(key, tmp)
                dfs.append(pd.read_parquet(tmp))
                LOGGER.info("Silver chargé : %s", key)

            df = pd.concat(dfs, ignore_index=True)
            LOGGER.info(
                "Silver consolidé : %d lignes, %d colonnes",
                df.shape[0],
                df.shape[1],
            )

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

            usage_by_station = (
                df.groupby(
                    ["city", "station_id", "station_name"], as_index=False
                )["load_factor"]
                .mean()
                .sort_values("load_factor", ascending=False)
            )
            LOGGER.info("usage_by_station : %d lignes", len(usage_by_station))
            _upload_df_as_parquet(
                usage_by_station, _build_gold_key("usage_by_station", execution_ts)
            )

            city_supply = (
                df.groupby("city", as_index=False)[["bikes_available", "free_slots"]]
                .mean()
                .rename(
                    columns={
                        "bikes_available": "avg_bikes_available",
                        "free_slots": "avg_free_slots",
                    }
                )
            )
            LOGGER.info("city_supply : %d lignes", len(city_supply))
            _upload_df_as_parquet(
                city_supply, _build_gold_key("city_supply", execution_ts)
            )

            df["hour"] = pd.to_datetime(
                df["timestamp"], errors="coerce", utc=True
            ).dt.floor("h")
            hourly_usage = (
                df.groupby("hour", as_index=False)["load_factor"]
                .mean()
                .sort_values("load_factor", ascending=False)
            )
            LOGGER.info("hourly_usage : %d lignes", len(hourly_usage))
            _upload_df_as_parquet(
                hourly_usage, _build_gold_key("hourly_usage", execution_ts)
            )

            geo_balance = (
                df.groupby("city", as_index=False)[["bikes_available", "free_slots"]]
                .sum()
                .assign(
                    total_capacity=lambda frame: frame["bikes_available"]
                    + frame["free_slots"]
                )
            )
            LOGGER.info("geo_balance : %d lignes", len(geo_balance))
            _upload_df_as_parquet(
                geo_balance, _build_gold_key("geo_balance", execution_ts)
            )

            critical_stations = (
                df[(df["load_factor"] > 0.9) | (df["bikes_available"] < 2)]
                .groupby(
                    ["city", "station_id", "station_name"], as_index=False
                )["load_factor"]
                .mean()
                .sort_values("load_factor", ascending=False)
            )
            LOGGER.info("critical_stations : %d lignes", len(critical_stations))
            _upload_df_as_parquet(
                critical_stations,
                _build_gold_key("critical_stations", execution_ts),
            )

            LOGGER.info(
                "compute_gold_metrics terminé avec succès pour %s",
                execution_ts.isoformat(),
            )
        except Exception as exc:
            LOGGER.exception("Erreur dans compute_gold_metrics : %s", exc)
            raise

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def finalize_run(**context: Any) -> None:
        dag_run = context.get("dag_run")
        task_instances: List[TaskInstance] = (
            dag_run.get_task_instances() if dag_run else []
        )
        summary = {ti.task_id: str(ti.state) for ti in task_instances}
        LOGGER.info("Finalisation du DAG. États : %s", summary)

    city_prefixes = check_bronze_ready()
    silver_keys = bronze_city_to_silver.expand(city_prefix=city_prefixes)
    gold = compute_gold_metrics(silver_keys)
    fin = finalize_run()

    start >> city_prefixes
    gold >> fin


citybikes_dag = citybikes_pipeline()
