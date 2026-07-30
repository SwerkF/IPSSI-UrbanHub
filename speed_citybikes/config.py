import os

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
KAFKA_TOPIC_RAW = os.environ.get("KAFKA_TOPIC_CITYBIKES_RAW", "citybikes.raw")
KAFKA_TOPIC_CRITICAL = os.environ.get("KAFKA_TOPIC_CITYBIKES_CRITICAL", "citybikes.critical")

SPEED_WINDOW_SECONDS = int(os.environ.get("SPEED_WINDOW_SECONDS", "300"))
SPEED_WINDOW_EXPIRES_SECONDS = int(os.environ.get("SPEED_WINDOW_EXPIRES_SECONDS", "900"))

CRITICAL_LOAD_FACTOR_THRESHOLD = float(os.environ.get("SPEED_CRITICAL_LOAD_FACTOR", "0.9"))
CRITICAL_MIN_BIKES = int(os.environ.get("SPEED_CRITICAL_MIN_BIKES", "2"))

SERVING_PG_HOST = os.environ.get("SERVING_PG_HOST", "postgres-serving")
SERVING_PG_PORT = os.environ.get("SERVING_PG_PORT", "5432")
SERVING_PG_DB = os.environ.get("SERVING_PG_DB", "urbanhub_serving")
SERVING_PG_USER = os.environ.get("SERVING_PG_USER", "urbanhub")
SERVING_PG_PASSWORD = os.environ.get("SERVING_PG_PASSWORD", "")
