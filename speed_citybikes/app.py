"""Agent Faust — couche speed CityBikes (T2.1 / T2.2 / T2.3).

Consomme `citybikes.raw` (Avro), agrège par station sur une fenêtre tumbling de
`SPEED_WINDOW_SECONDS` (5 min par défaut) et calcule `load_factor` — même
définition que `compute_gold_metrics` dans dags/citybikes_velov_pipeline.py.
Toutes les `SPEED_WINDOW_SECONDS`, la fenêtre écoulée est flushée : upsert dans
`serving_station_metrics` (Postgres) et publication des stations critiques
(>90% chargé ou <2 vélos) sur le topic `citybikes.critical`.

Lancement : `faust -A speed_citybikes.app worker -l info`.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

import faust

from .avro_codec import decode_station
from .config import (
    CRITICAL_LOAD_FACTOR_THRESHOLD,
    CRITICAL_MIN_BIKES,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_CRITICAL,
    KAFKA_TOPIC_RAW,
    SPEED_WINDOW_EXPIRES_SECONDS,
    SPEED_WINDOW_SECONDS,
)
from .postgres_sink import upsert_station_metrics

LOGGER = logging.getLogger("speed_citybikes.app")

app = faust.App(
    "speed-citybikes",
    broker=f"kafka://{KAFKA_BOOTSTRAP_SERVERS}",
    store="memory://",
    topic_partitions=1,
)

raw_topic = app.topic(
    KAFKA_TOPIC_RAW, key_type=str, value_type=bytes, value_serializer="raw"
)


class CriticalAlert(faust.Record, serializer="json"):
    city: str
    station_id: str
    station_name: Optional[str]
    latitude: Optional[float]
    longitude: Optional[float]
    bikes_available: int
    free_slots: int
    load_factor: float
    window_start: str
    window_end: str


critical_topic = app.topic(KAFKA_TOPIC_CRITICAL, key_type=str, value_type=CriticalAlert)

_window_expires = timedelta(seconds=SPEED_WINDOW_EXPIRES_SECONDS)

bikes_sum_table = app.Table("speed-citybikes-bikes-sum", default=int).tumbling(
    SPEED_WINDOW_SECONDS, expires=_window_expires
)
slots_sum_table = app.Table("speed-citybikes-slots-sum", default=int).tumbling(
    SPEED_WINDOW_SECONDS, expires=_window_expires
)
count_table = app.Table("speed-citybikes-obs-count", default=int).tumbling(
    SPEED_WINDOW_SECONDS, expires=_window_expires
)

# Dernières métadonnées connues par station (pas de fenêtrage : juste "la dernière
# valeur vue"), utilisées pour enrichir la ligne upsertée / l'alerte critique.
station_info_table = app.Table("speed-citybikes-station-info", default=dict)

# Clés de station observées depuis le démarrage du process — indique à flush_window()
# quelles stations parcourir. État local au worker (pas de Table Faust) : pas besoin de
# durabilité entre redémarrages, la couche batch reste la source de vérité (Lambda).
_known_station_keys: set[str] = set()


def _station_key(city: str, station_id: str) -> str:
    return f"{city}:{station_id}"


@app.agent(raw_topic)
async def consume_raw(stream: faust.StreamT) -> None:
    async for key, raw_value in stream.items():
        try:
            record = decode_station(raw_value)
        except Exception:
            LOGGER.exception("Message Avro illisible sur %s (clé=%s)", KAFKA_TOPIC_RAW, key)
            continue

        city = record.get("city")
        station_id = record.get("station_id")
        if not city or not station_id:
            continue

        station_key = _station_key(city, station_id)
        bikes = record.get("free_bikes") or 0
        slots = record.get("empty_slots") or 0

        bikes_sum_table[station_key] += bikes
        slots_sum_table[station_key] += slots
        count_table[station_key] += 1
        station_info_table[station_key] = {
            "city": city,
            "station_id": station_id,
            "station_name": record.get("station_name"),
            "latitude": record.get("latitude"),
            "longitude": record.get("longitude"),
        }
        _known_station_keys.add(station_key)


@app.timer(interval=SPEED_WINDOW_SECONDS)
async def flush_window() -> None:
    if not _known_station_keys:
        return

    window_end = datetime.now(timezone.utc)
    window_start = window_end - timedelta(seconds=SPEED_WINDOW_SECONDS)
    rows = []
    critical_alerts = []

    for station_key in list(_known_station_keys):
        # .now() : lecture hors contexte de stream (le timer n'a pas d'event courant),
        # donc fenêtre déterminée par horloge murale plutôt que par timestamp du message.
        count = count_table[station_key].now()
        if not count:
            continue

        info = station_info_table[station_key]
        bikes_available = round(bikes_sum_table[station_key].now() / count)
        free_slots = round(slots_sum_table[station_key].now() / count)
        capacity = bikes_available + free_slots
        load_factor = (bikes_available / capacity) if capacity else 0.0
        is_critical = (
            load_factor > CRITICAL_LOAD_FACTOR_THRESHOLD
            or bikes_available < CRITICAL_MIN_BIKES
        )

        rows.append(
            {
                "city": info["city"],
                "station_id": info["station_id"],
                "station_name": info.get("station_name"),
                "latitude": info.get("latitude"),
                "longitude": info.get("longitude"),
                "bikes_available": bikes_available,
                "free_slots": free_slots,
                "load_factor": load_factor,
                "is_critical": is_critical,
                "window_start": window_start,
                "window_end": window_end,
            }
        )

        if is_critical:
            critical_alerts.append(
                (
                    station_key,
                    CriticalAlert(
                        city=info["city"],
                        station_id=info["station_id"],
                        station_name=info.get("station_name"),
                        latitude=info.get("latitude"),
                        longitude=info.get("longitude"),
                        bikes_available=bikes_available,
                        free_slots=free_slots,
                        load_factor=load_factor,
                        window_start=window_start.isoformat(),
                        window_end=window_end.isoformat(),
                    ),
                )
            )

    if rows:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, upsert_station_metrics, rows)

    for station_key, alert in critical_alerts:
        await critical_topic.send(key=station_key, value=alert)

    LOGGER.info(
        "Fenêtre [%s, %s] : %d station(s), %d critique(s)",
        window_start.isoformat(), window_end.isoformat(), len(rows), len(critical_alerts),
    )


if __name__ == "__main__":
    app.main()
