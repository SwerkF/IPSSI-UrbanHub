# IPSSI-UrbanHub

Pipeline data Big Data pour données urbaines (vélos en libre-service, météo, pollution IOT) : data lake S3, orchestration batch Airflow, couche temps réel Kafka/Faust, serving Postgres/TimescaleDB, dashboard Streamlit.

Architecture détaillée et justification des choix technologiques : [docs/architecture-big-data.md](docs/architecture-big-data.md).

## Vue d'ensemble

```
API CityBikes ──► Kafka (citybikes.raw) ──► Kafka Connect S3 Sink ──► bronze (S3)
                          │                                              │
                          │                                        DAG Airflow
                          ▼                                       (silver → gold)
                    Faust (speed-citybikes)                              │
                          │                                              ▼
                          └──────────► Postgres serving ◄── gold_to_postgres
                                              │
                                       Dashboard Streamlit
```

- **Data lake** : bucket S3 Garage (`ipssi-datalake`), couches bronze/silver/gold.
- **Batch** : Airflow (LocalExecutor), 3 DAGs — `citybikes_bronze_silver_gold` (*/5min), `weather_batch_pipeline` (annuel), `iot_pollution_pipeline` (horaire).
- **Speed layer** : Kafka + agent Faust (`speed_citybikes/`), uniquement sur le flux CityBikes (seul flux avec une vraie vélocité, cf. [docs/architecture-big-data.md §2](docs/architecture-big-data.md)).
- **Serving** : Postgres/TimescaleDB (`postgres-serving`), tables `serving_station_metrics` (vue live) et `serving_gold_metrics` (vue batch).
- **Dashboard** : Streamlit, 3 modules (CityBike temps réel, Météo, Pollution IOT).

## Prérequis

- Docker Desktop (ou Docker Engine + Compose v2)
- Un accès S3 compatible (Garage) : endpoint, access key, secret key, bucket
- Optionnel : une clé API [OpenAQ](https://explore.openaq.org/register) pour `iot_pollution_pipeline` (sans elle, seul ce DAG échoue — le reste de la stack fonctionne normalement)

## 1. Configuration

```bash
cp .env.example .env
```

Renseigner dans `.env` :

| Variable | Description |
|---|---|
| `IPSSI_S3_ENDPOINT`, `IPSSI_S3_ACCESS_KEY`, `IPSSI_S3_SECRET_KEY`, `IPSSI_S3_BUCKET`, `IPSSI_S3_REGION` | Accès au data lake S3 (Garage) |
| `OPENAQ_API_KEY` | Clé API OpenAQ (DAG `iot_pollution_pipeline` uniquement) |
| `SERVING_PG_PASSWORD` | **À changer** — ne pas laisser `change-me-in-production` |
| `KAFKA_*`, `SCHEMA_REGISTRY_*` | Déjà câblés sur les noms de service Docker, à ne toucher que pour un usage hors Docker |
| `SPEED_*` | Paramètres de la fenêtre Faust (durée, seuils station critique) |

## 2. Démarrage

Monter par couches (pas tout d'un coup) pour isoler une éventuelle panne à sa source :

```bash
# Stockage
docker compose up -d postgres postgres-serving
docker compose up postgres-serving-migrate      # one-shot, doit finir "Exited (0)"

# Kafka
docker compose up -d kafka schema-registry
docker compose up -d kafka-connect
docker compose up kafka-connect-init            # one-shot, enregistre le connector S3 Sink

# Ingestion + speed layer
docker compose up -d citybikes-producer speed-citybikes

# Batch (Airflow) + dashboard
docker compose up -d airflow-init
docker compose up -d airflow-webserver airflow-scheduler dashboard
```

**Étape obligatoire** : les DAGs sont **pausés par défaut** à la première création (comportement standard Airflow). Les dépauser sinon rien ne s'exécute jamais :

```bash
docker compose exec airflow-scheduler airflow dags unpause citybikes_bronze_silver_gold
docker compose exec airflow-scheduler airflow dags unpause weather_batch_pipeline
docker compose exec airflow-scheduler airflow dags unpause iot_pollution_pipeline
```

## 3. Accès

| Service | URL | Identifiants |
|---|---|---|
| Dashboard | http://localhost:8501 | — |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka Connect REST | http://localhost:8083 | — |
| Schema Registry | http://localhost:8081 | — |
| Postgres serving | `localhost:5433` | `.env` (`SERVING_PG_*`) |
| Postgres Airflow | `localhost:5432` | airflow / airflow |

## 4. Vérifier que tout tourne

Checklist complète avec commandes prêtes à copier : [docs/e2e-test-plan.md](docs/e2e-test-plan.md).

Vérifications rapides :

```bash
# Connector S3 sink RUNNING
curl -s http://localhost:8083/connectors/citybikes-s3-sink/status

# Speed layer alimente Postgres
docker exec -it postgres-serving psql -U urbanhub -d urbanhub_serving -c \
  "SELECT city, count(*), max(updated_at) FROM serving_station_metrics GROUP BY city;"

# Déclencher un run batch manuellement (sinon attendre le prochain cron)
docker compose exec airflow-scheduler airflow dags trigger citybikes_bronze_silver_gold
```

## 5. Problèmes connus

- **Scripts `.sh` cassés après `git clone` sur Windows** (`set: illegal option -`) : Git convertit les fins de ligne en CRLF par défaut, ce qui casse les scripts shell exécutés dans les conteneurs Linux. `.gitattributes` force le LF sur `*.sh`/`*.py`/`Dockerfile`/`*.sql` — un `git clone` récent ne devrait plus avoir le problème. Si ça arrive quand même : `git rm --cached -r . && git reset --hard` pour forcer le re-checkout avec les bons attributs.
- **DAGs qui restent en `queued` indéfiniment** : ils sont pausés (cf. §2). `airflow dags list` pour vérifier `is_paused`.
- **`429 Too Many Requests` sur l'API CityBikes** : `citybikes-producer` (poll toutes les 30s) et la tâche `fetch_city_to_bronze` du DAG interrogent la même API publique en parallèle ; un usage intensif (tests répétés, déclenchements manuels multiples) peut déclencher un rate-limit temporaire côté `api.citybik.es`. Ça se résout tout seul en quelques minutes (le DAG a des retries automatiques configurés).
- **`iot_pollution_pipeline` échoue sur `compute_pollution_gold`** : vérifier que `OPENAQ_API_KEY` est une vraie clé dans `.env`, pas le placeholder.

## 6. Documentation

- [docs/architecture-big-data.md](docs/architecture-big-data.md) — architecture Lambda cible et justification des choix technologiques (pourquoi Kafka et pas RabbitMQ, pourquoi Faust et pas Spark Streaming, etc.)
- [docs/task-breakdown.md](docs/task-breakdown.md) — répartition des tâches et suivi du projet
- [docs/e2e-test-plan.md](docs/e2e-test-plan.md) — plan de test bout-en-bout, couche par couche
