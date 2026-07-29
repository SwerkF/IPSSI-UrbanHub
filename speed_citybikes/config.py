import os

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
KAFKA_TOPIC_RAW = os.environ.get("KAFKA_TOPIC_CITYBIKES_RAW", "citybikes.raw")
KAFKA_TOPIC_CRITICAL = os.environ.get("KAFKA_TOPIC_CITYBIKES_CRITICAL", "citybikes.critical")

# Fenêtre tumbling (T2.1) — cf. docs/architecture-big-data.md §3.
SPEED_WINDOW_SECONDS = int(os.environ.get("SPEED_WINDOW_SECONDS", "300"))
SPEED_WINDOW_EXPIRES_SECONDS = int(os.environ.get("SPEED_WINDOW_EXPIRES_SECONDS", "900"))

# Seuils station critique (T2.2) — mêmes valeurs que compute_gold_metrics
# (dags/citybikes_velov_pipeline.py) : load_factor > 90% ou moins de 2 vélos.
CRITICAL_LOAD_FACTOR_THRESHOLD = float(os.environ.get("SPEED_CRITICAL_LOAD_FACTOR", "0.9"))
CRITICAL_MIN_BIKES = int(os.environ.get("SPEED_CRITICAL_MIN_BIKES", "2"))

# Postgres serving (T2.3) — mêmes variables que serving/migrations/apply_migrations.py.
SERVING_PG_HOST = os.environ.get("SERVING_PG_HOST", "postgres-serving")
SERVING_PG_PORT = os.environ.get("SERVING_PG_PORT", "5432")
SERVING_PG_DB = os.environ.get("SERVING_PG_DB", "urbanhub_serving")
SERVING_PG_USER = os.environ.get("SERVING_PG_USER", "urbanhub")
SERVING_PG_PASSWORD = os.environ.get("SERVING_PG_PASSWORD", "")
