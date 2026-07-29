import json
import signal
import time
from datetime import datetime
from pathlib import Path

import pytz
import requests
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from config import (
    API_BASE_URL,
    CITY_NETWORKS,
    CITYBIKES_POLL_INTERVAL_SECONDS,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_RAW,
    SCHEMA_REGISTRY_URL,
)

AVRO_SCHEMA_PATH = Path(__file__).parent / "schemas" / "citybikes_station.avsc"

_shutdown = False


def fetch_city_data(city_name: str, network_id: str) -> dict:
    url = f"{API_BASE_URL}/{network_id}"
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        return {
            "city": city_name,
            "network_id": network_id,
            "data": data,
            "timestamp": datetime.now(pytz.UTC).isoformat(),
            "success": True,
            "error": None
        }
    except Exception as e:
        return {
            "city": city_name,
            "network_id": network_id,
            "data": None,
            "timestamp": datetime.now(pytz.UTC).isoformat(),
            "success": False,
            "error": str(e)
        }


def extract_stations_data(city_data: dict) -> list:
    if not city_data["success"] or not city_data["data"]:
        return []

    city_name = city_data["city"]
    network_data = city_data["data"]["network"]
    stations = network_data.get("stations", [])

    records = []
    for station in stations:
        extra_info = station.get("extra") or {}
        record = {
            "city": city_name,
            "network_id": city_data["network_id"],
            "station_id": station.get("id"),
            "station_name": station.get("name"),
            "latitude": station.get("latitude"),
            "longitude": station.get("longitude"),
            "free_bikes": station.get("free_bikes"),
            "empty_slots": station.get("empty_slots"),
            "timestamp": station.get("timestamp"),
            "collection_timestamp": city_data["timestamp"],
            "extra_info_json": json.dumps(extra_info, ensure_ascii=False, default=str),
        }

        records.append(record)

    return records


def create_producer() -> SerializingProducer:
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_schema_str = AVRO_SCHEMA_PATH.read_text(encoding="utf-8")
    avro_serializer = AvroSerializer(
        schema_registry_client,
        avro_schema_str,
        conf={"auto.register.schemas": True},
    )

    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
    }
    return SerializingProducer(producer_conf)


def _delivery_report(err, msg) -> None:
    if err is not None:
        print(f"[ERROR] Échec de livraison Kafka : {err}")


def produce_records(producer: SerializingProducer, records: list) -> None:
    for record in records:
        key = f"{record['city']}:{record['station_id']}"
        producer.produce(
            topic=KAFKA_TOPIC_RAW,
            key=key,
            value=record,
            on_delivery=_delivery_report,
        )
    producer.poll(0)


def collect_all_cities(producer: SerializingProducer) -> dict:
    print(f"Starting bike data collection at {datetime.now(pytz.UTC).isoformat()}")

    results = {"success": 0, "failed": 0, "records": 0}

    for city_name, network_id in CITY_NETWORKS.items():
        print(f"\nCollecting data for {city_name} ({network_id})...")

        city_data = fetch_city_data(city_name, network_id)

        if not city_data["success"]:
            print(f"[ERROR] Failed to fetch data: {city_data['error']}")
            results["failed"] += 1
            continue

        stations_data = extract_stations_data(city_data)

        if not stations_data:
            print(f"[ERROR] No stations data found")
            results["failed"] += 1
            continue

        print(f"  Found {len(stations_data)} stations")

        try:
            produce_records(producer, stations_data)
            print(f"  [OK] Published {len(stations_data)} records to {KAFKA_TOPIC_RAW}")
            results["success"] += 1
            results["records"] += len(stations_data)
        except Exception as e:
            print(f"[ERROR] Failed to publish {city_name} to Kafka: {e}")
            results["failed"] += 1

    producer.flush(timeout=30)

    print(f"\n{'='*60}")
    print(
        f"Collection completed: {results['success']} successful, "
        f"{results['failed']} failed, {results['records']} records published"
    )
    print(f"{'='*60}\n")

    return results


def _handle_shutdown(signum, frame) -> None:
    global _shutdown
    print(f"\nSignal {signum} reçu, arrêt en cours...")
    _shutdown = True


def run_forever() -> None:
    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    producer = create_producer()
    print(
        f"Producer CityBikes démarré : topic={KAFKA_TOPIC_RAW}, "
        f"bootstrap={KAFKA_BOOTSTRAP_SERVERS}, "
        f"intervalle={CITYBIKES_POLL_INTERVAL_SECONDS}s"
    )

    while not _shutdown:
        collect_all_cities(producer)
        for _ in range(CITYBIKES_POLL_INTERVAL_SECONDS):
            if _shutdown:
                break
            time.sleep(1)

    producer.flush(timeout=30)
    print("Producer arrêté proprement.")


if __name__ == "__main__":
    run_forever()
