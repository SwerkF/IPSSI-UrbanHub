"""Connexion et upsert vers la base serving Postgres/TimescaleDB."""
from __future__ import annotations

import os
from typing import Any, Dict, List

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

load_dotenv()

_connection = None

_UPSERT_GOLD_METRICS_SQL = """
INSERT INTO serving_gold_metrics (
    metric_name, dimension_key, city, station_id, station_name,
    metric_hour, payload, execution_ts
) VALUES (
    %(metric_name)s, %(dimension_key)s, %(city)s, %(station_id)s, %(station_name)s,
    %(metric_hour)s, %(payload)s, %(execution_ts)s
)
ON CONFLICT (metric_name, dimension_key) DO UPDATE SET
    city = EXCLUDED.city,
    station_id = EXCLUDED.station_id,
    station_name = EXCLUDED.station_name,
    metric_hour = EXCLUDED.metric_hour,
    payload = EXCLUDED.payload,
    execution_ts = EXCLUDED.execution_ts,
    computed_at = now();
"""


def _get_connection():
    global _connection
    if _connection is None or _connection.closed:
        _connection = psycopg2.connect(
            host=os.environ.get("SERVING_PG_HOST", "postgres-serving"),
            port=os.environ.get("SERVING_PG_PORT", "5432"),
            dbname=os.environ.get("SERVING_PG_DB", "urbanhub_serving"),
            user=os.environ.get("SERVING_PG_USER", "urbanhub"),
            password=os.environ["SERVING_PG_PASSWORD"],
        )
    return _connection


def upsert_gold_metrics(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return

    conn = _get_connection()
    payload_rows = [
        {**row, "payload": psycopg2.extras.Json(row["payload"])} for row in rows
    ]
    try:
        with conn.cursor() as cur:
            cur.executemany(_UPSERT_GOLD_METRICS_SQL, payload_rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
