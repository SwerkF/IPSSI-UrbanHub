"""Upsert des métriques speed layer (fenêtre 5 min) dans serving_station_metrics.

Cf. serving/migrations/0002_create_serving_station_metrics.sql pour le schéma et
la requête d'upsert de référence (T2.3).
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List

import psycopg2

from .config import (
    SERVING_PG_DB,
    SERVING_PG_HOST,
    SERVING_PG_PASSWORD,
    SERVING_PG_PORT,
    SERVING_PG_USER,
)

LOGGER = logging.getLogger("speed_citybikes.postgres_sink")

_UPSERT_SQL = """
INSERT INTO serving_station_metrics (
    city, station_id, station_name, latitude, longitude,
    bikes_available, free_slots, load_factor, is_critical,
    window_start, window_end, updated_at
) VALUES (
    %(city)s, %(station_id)s, %(station_name)s, %(latitude)s, %(longitude)s,
    %(bikes_available)s, %(free_slots)s, %(load_factor)s, %(is_critical)s,
    %(window_start)s, %(window_end)s, now()
)
ON CONFLICT (city, station_id) DO UPDATE SET
    station_name = EXCLUDED.station_name,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    bikes_available = EXCLUDED.bikes_available,
    free_slots = EXCLUDED.free_slots,
    load_factor = EXCLUDED.load_factor,
    is_critical = EXCLUDED.is_critical,
    window_start = EXCLUDED.window_start,
    window_end = EXCLUDED.window_end,
    updated_at = now();
"""

_connection = None


def _get_connection():
    global _connection
    if _connection is None or _connection.closed:
        _connection = psycopg2.connect(
            host=SERVING_PG_HOST,
            port=SERVING_PG_PORT,
            dbname=SERVING_PG_DB,
            user=SERVING_PG_USER,
            password=SERVING_PG_PASSWORD,
        )
    return _connection


def upsert_station_metrics(rows: List[Dict[str, Any]]) -> None:
    """Appelé depuis un executor (bloquant) — voir app.py::flush_window."""
    if not rows:
        return

    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.executemany(_UPSERT_SQL, rows)
        conn.commit()
        LOGGER.info("Upsert serving_station_metrics : %d station(s)", len(rows))
    except Exception:
        conn.rollback()
        LOGGER.exception("Échec upsert serving_station_metrics (%d lignes)", len(rows))
        raise
