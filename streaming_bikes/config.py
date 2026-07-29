import os

CITY_NETWORKS = {
    "Lyon": "velov",
    "Paris": "velib",
    "Marseille": "le-velo",
    "Strasbourg": "velhop",
    "Lille": "vlille",
    "Bordeaux": "v3-bordeaux",
    "Rennes": "le-velo-star"
}

API_BASE_URL = "https://api.citybik.es/v2/networks"

BRONZE_PREFIX = "bronze/city-bike"
SILVER_PREFIX = "silver/city-bike"
GOLD_PREFIX = "gold/city-bike"

# Ingestion Kafka (couche speed) — voir docs/architecture-big-data.md
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
KAFKA_TOPIC_RAW = os.environ.get("KAFKA_TOPIC_CITYBIKES_RAW", "citybikes.raw")
CITYBIKES_POLL_INTERVAL_SECONDS = int(os.environ.get("CITYBIKES_POLL_INTERVAL_SECONDS", "30"))
