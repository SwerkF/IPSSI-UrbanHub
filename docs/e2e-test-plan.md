# UrbanHub — Plan de test bout-en-bout (T5.2)

Vérifie toute la chaîne CityBike : API → Kafka → (batch Airflow + speed Faust) → Postgres serving → Dashboard. Prévoit ~15-20 min (le temps qu'un cycle Airflow tourne).

## 0. Prérequis

```bash
cp .env.example .env
```

Renseigner dans `.env` : `IPSSI_S3_*` (credentials Garage), `OPENAQ_API_KEY`, et changer `SERVING_PG_PASSWORD` (ne pas laisser `change-me-in-production`).

## 1. Démarrage par couches (pas tout d'un coup, pour isoler les pannes)

```bash
# Couche stockage/orchestration
docker compose up -d postgres postgres-serving
docker compose ps postgres postgres-serving   # les deux "healthy"

# Migrations schéma serving (one-shot, doit finir avec exit 0)
docker compose up postgres-serving-migrate
docker compose ps postgres-serving-migrate    # "Exited (0)"

# Couche Kafka
docker compose up -d kafka schema-registry
docker compose ps kafka schema-registry       # "healthy"

docker compose up -d kafka-connect
docker compose up kafka-connect-init          # enregistre le connector, doit finir exit 0

# Producers + speed layer
docker compose up -d citybikes-producer speed-citybikes

# Batch (Airflow) + dashboard
docker compose up -d airflow-init
docker compose up -d airflow-webserver airflow-scheduler dashboard
```

Si une étape échoue, `docker compose logs <service> --tail 100` avant de continuer — ne pas empiler les couches sur une base cassée.

## 2. Vérification couche par couche

### 2.1 Ingestion (Kafka)

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:9092
# doit lister : citybikes.raw, citybikes.critical (+ topics internes _connect-*, _schemas)

docker compose logs citybikes-producer --tail 20
# doit logguer un poll + publish toutes les ~30s (CITYBIKES_POLL_INTERVAL_SECONDS)
```

### 2.2 Batch — Kafka Connect S3 Sink

```bash
curl -s http://localhost:8083/connectors/citybikes-s3-sink/status | jq
# .connector.state == "RUNNING", .tasks[0].state == "RUNNING"
```

Vérifier que du bronze arrive (via le client S3/Garage habituel, ou `docker compose exec kafka-connect` + AWS CLI si dispo) : nouveaux objets sous `bronze/city-bike/<Ville>/...` à intervalle `rotate.schedule.interval.ms` (5 min).

### 2.3 Speed layer (Faust)

```bash
docker compose logs speed-citybikes --tail 30
# doit logguer consommation + flush de fenêtre toutes les ~5 min

docker exec -it postgres-serving psql -U "$SERVING_PG_USER" -d "$SERVING_PG_DB" -c \
  "SELECT city, count(*), max(updated_at) FROM serving_station_metrics GROUP BY city;"
# une ligne par ville, updated_at récent (< 10 min)

docker exec -it postgres-serving psql -U "$SERVING_PG_USER" -d "$SERVING_PG_DB" -c \
  "SELECT count(*) FROM serving_station_metrics WHERE is_critical;"
```

### 2.4 Batch — Airflow (DAG citybikes)

Interface http://localhost:8080 (admin/admin), ou CLI :

```bash
docker compose exec airflow-scheduler airflow dags trigger citybikes_bronze_silver_gold
docker compose exec airflow-scheduler airflow dags list-runs -d citybikes_bronze_silver_gold
```

Attendre le run complet (toutes les tâches `success`, y compris `gold_to_postgres`), puis :

```bash
docker exec -it postgres-serving psql -U "$SERVING_PG_USER" -d "$SERVING_PG_DB" -c \
  "SELECT metric_name, count(*), max(computed_at) FROM serving_gold_metrics GROUP BY metric_name;"
# 5 lignes (usage_by_station, city_supply, hourly_usage, geo_balance, critical_stations)
```

### 2.5 Non-régression batch (T3.3) — weather / iot_pollution

```bash
docker compose exec airflow-scheduler airflow dags trigger weather_batch_pipeline
docker compose exec airflow-scheduler airflow dags trigger iot_pollution_pipeline
docker compose exec airflow-scheduler airflow dags list-runs -d weather_batch_pipeline --limit 1
docker compose exec airflow-scheduler airflow dags list-runs -d iot_pollution_pipeline --limit 1
```

Les deux doivent réussir exactement comme avant (aucune dépendance Kafka/Postgres serving introduite).

### 2.6 Dashboard (T4.1)

Ouvrir http://localhost:8501, onglet **CityBike** :
- Carte peuplée, marqueurs colorés par charge.
- Caption sous le titre : `chargé en X ms` — noter la valeur (doit être de l'ordre de quelques dizaines/centaines de ms, pas des secondes).
- Onglet **Offre par ville** peuplé (vient de `serving_gold_metrics`, donc seulement après qu'un run Airflow ait complété §2.4).
- Onglet **Stations critiques** : cohérent avec la requête SQL de 2.3.
- Onglet **Évolution** : peuplé si au moins 2 runs Airflow ont eu lieu (lit S3, pas Postgres — attendu, cf. `docs/architecture-big-data.md`).
- Basculer sur **Météo** / **Pollution IOT** : doit fonctionner exactement comme avant (aucune régression, ces modules ne touchent pas Postgres).

## 3. Nettoyage

```bash
docker compose down          # garde les volumes (postgres-serving-data, etc.)
docker compose down -v       # reset complet si besoin de repartir de zéro
```

## 4. Grille de résultat (à remplir en le faisant)

| Vérif | OK/KO | Note |
|---|---|---|
| postgres-serving-migrate exit 0 | | |
| Topics Kafka créés | | |
| citybikes-producer publie | | |
| Connector S3 sink RUNNING | | |
| speed-citybikes upsert serving_station_metrics | | |
| DAG citybikes_bronze_silver_gold : gold_to_postgres success | | |
| serving_gold_metrics peuplé (5 métriques) | | |
| DAG weather_batch_pipeline OK (non-régression) | | |
| DAG iot_pollution_pipeline OK (non-régression) | | |
| Dashboard CityBike peuplé, timing affiché | | |
| Dashboard Météo/IOT non régressés | | |
