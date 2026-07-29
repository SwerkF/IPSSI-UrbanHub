## Learned User Preferences

- Toujours répondre en français.
- Ne jamais utiliser de type assertions (`variable as Type`, `as unknown as any`, etc.).
- Toujours créer des enums et des interfaces explicites.
- Ne jamais placer d'imports inline dans les corps de fonctions ou les annotations.
- Branche git principale de l'utilisateur : `oliwer`.
- Shell est PowerShell (Windows) — ne pas utiliser la syntaxe bash `||` ; utiliser la syntaxe PowerShell équivalente.

## Learned Workspace Facts

- Projet data pipeline Python/Airflow orchestré via Docker Compose (LocalExecutor + Postgres).
- Trois DAGs actifs : `citybikes_bronze_silver_gold` (schedule `*/5 * * * *`), `weather_batch_pipeline` (schedule `@yearly`), `iot_pollution_pipeline` (schedule `0 * * * *`).
- Villes couvertes : Lyon (velov), Paris (velib), Marseille (le-velo), Strasbourg (velhop), Lille (vlille), Bordeaux (v3-bordeaux), Rennes (le-velo-star).
- Le stockage S3 utilise Garage (compatible S3, non AWS) : endpoint `https://s3.kreio.fr`, région `garage`.
- Variables S3 : `IPSSI_S3_ENDPOINT`, `IPSSI_S3_ACCESS_KEY`, `IPSSI_S3_SECRET_KEY`, `IPSSI_S3_BUCKET`, `IPSSI_S3_REGION` ; bucket : `ipssi-datalake` (couches bronze / silver / gold).
- Chemins CityBike — bronze : `bronze/city-bike/<Ville>/<YYYY>/<MM>/<DD>/bikes_<YYYYMMDD_HHMMSS>.json` ; silver : `silver/city-bike/<Ville>/<YYYY>/<MM>/<DD>/<HH>/<MM>/stations.parquet` ; gold : `gold/city-bike/<metric>/<YYYY>/<MM>/<DD>/<HH>/<MM>.parquet`.
- Chemins météo — silver : `silver/batch_weather/<station_id>/<YYYY>/<MM>/data.parquet` ; gold : `gold/batch_weather/<metric>.parquet` (fichier unique écrasé à chaque run).
- Chemins IOT pollution — bronze : `bronze/iot_pollution/<YYYY>/<city>/pollution_raw_<ts>.json` ; silver : `silver/iot_pollution/<YYYY>/<city>/pollution_clean_<ts>.parquet` ; gold : `gold/iot_pollution/<metric>.parquet`.
- Dashboard Streamlit (port 8501) intégré dans docker-compose comme service `dashboard` ; modules : CityBike (temps réel), Météo (historique NOAA) et IOT Pollution.
- Les utilitaires communs se trouvent dans `common/` à la racine du projet, monté dans Docker à `/opt/airflow/common`.
- OpenAQ v3 requiert une API key (`OPENAQ_API_KEY` dans `.env`) ; les paramètres `city=` et `country=` sont ignorés → utiliser `iso=FR` + filtre haversine local ; délai de publication des capteurs FR : 24-72 h → `FETCH_WINDOW_HOURS ≥ 72`.
- Variables d'env du `.env` dans `docker-compose.yml` doivent être déclarées explicitement `VAR: ${VAR}` dans `environment:` — l'`env_file` dans les anchors YAML (`<<:`) est peu fiable ; pour recharger les variables d'env, utiliser `docker compose up -d --force-recreate` (pas `restart`).
- Migration Lambda CityBikes (Dev A — ingestion/broker) : `streaming_bikes/` est devenu un **producer Kafka** long-running (plus de cron/upload S3 direct) qui poll l'API CityBikes toutes les `CITYBIKES_POLL_INTERVAL_SECONDS` (def. 30s) et publie sur le topic `citybikes.raw` (Avro, schéma `streaming_bikes/schemas/citybikes_station.avsc`, auto-enregistré dans Schema Registry). Services docker-compose ajoutés : `kafka` (KRaft, port host `9094`), `schema-registry` (port `8081`), `kafka-connect` (image custom `kafka/connect/Dockerfile` avec le plugin `confluentinc/kafka-connect-s3`, port `8083`), `kafka-connect-init` (one-shot, enregistre le connector `citybikes-s3-sink` via l'API REST) et `citybikes-producer`.
- Le connector S3 Sink (`kafka/connect/citybikes-s3-sink.json`) écrit dans `bronze/city-bike/city=<Ville>/...` en JSON ligne par ligne (un objet station aplati par ligne), partitionné par le champ `city`. **Ce n'est pas byte-identique** à l'ancien format bronze (`{"network": {"stations": [...]}}` en un seul fichier par ville/run) qu'attend `dags/citybikes_velov_pipeline.py::bronze_to_silver` — la tâche T3.3 (non-régression, Dev C) doit adapter le parsing bronze→silver ou pointer vers ce nouveau format avant de considérer la migration comme transparente.
- Speed layer CityBikes (Dev B — T2.1/T2.2/T2.3) : nouveau service `speed_citybikes/` (agent Faust, `faust -A speed_citybikes.app worker`). Consomme `citybikes.raw` (décodage Avro manuel via `confluent_kafka.schema_registry.avro.AvroDeserializer` — Faust ne gère pas le wire format Confluent nativement, topic consommé en `value_type=bytes`), agrège par station sur une fenêtre tumbling `SPEED_WINDOW_SECONDS` (300s def.) dans des `Table` Faust en mémoire (`store="memory://"`, pas de RocksDB), upsert `serving_station_metrics` toutes les `SPEED_WINDOW_SECONDS` et publie les stations critiques (load_factor > `SPEED_CRITICAL_LOAD_FACTOR`=0.9 ou < `SPEED_CRITICAL_MIN_BIKES`=2 vélos) sur le topic `citybikes.critical` (JSON, pas Avro — pas de consommateur Kafka Connect dessus). Service `speed-citybikes` dans `docker-compose.yml`, dépend de `kafka`, `schema-registry` et `postgres-serving-migrate` (attend que les migrations Postgres soient appliquées), ponté sur les réseaux `default` et `serving-net`.
