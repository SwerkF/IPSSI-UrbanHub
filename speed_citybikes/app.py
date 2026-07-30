"""Agent Faust — couche speed CityBikes.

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


class StationAgg(faust.Record, serializer="json"):
    """Cumul par station sur la fenêtre courante.

    Un seul champ Table (au lieu de trois : bikes_sum/slots_sum/count) pour
    n'écrire qu'une fois par message reçu sur le changelog Kafka interne.
    3 Tables séparées = 3 écritures Kafka par message ; à ~94 msg/s en entrée
    ça sature le buffer producer interne de Faust ("producer buffer full" en
    boucle, plus aucune fenêtre ne se ferme). Ici : 1 écriture par message.
    """

    bikes_sum: int = 0
    slots_sum: int = 0
    count: int = 0


critical_topic = app.topic(KAFKA_TOPIC_CRITICAL, key_type=str, value_type=CriticalAlert)

_window_expires = timedelta(seconds=SPEED_WINDOW_EXPIRES_SECONDS)

agg_table = app.Table("speed-citybikes-agg", default=StationAgg).tumbling(
    SPEED_WINDOW_SECONDS, expires=_window_expires
)

station_info_table = app.Table("speed-citybikes-station-info", default=dict)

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

        current = agg_table[station_key].now()
        agg_table[station_key] = StationAgg(
            bikes_sum=current.bikes_sum + bikes,
            slots_sum=current.slots_sum + slots,
            count=current.count + 1,
        )

        # station_name/latitude/longitude sont statiques : ne les réécrire
        # qu'à la première observation, pas à chaque message (cf. StationAgg).
        if station_key not in _known_station_keys:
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
        agg = agg_table[station_key].now()
        count = agg.count
        if not count:
            continue

        info = station_info_table[station_key]
        bikes_available = round(agg.bikes_sum / count)
        free_slots = round(agg.slots_sum / count)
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
