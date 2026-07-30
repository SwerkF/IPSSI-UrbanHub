# UrbanHub — Répartition des tâches (3 développeurs)

Basé sur [architecture-big-data.md](./architecture-big-data.md). Répartition par **domaine technique** (pas par couche Lambda) pour limiter les dépendances croisées et permettre un travail parallèle réel.

- **Dev A — Ingestion & Broker** (Kafka, producer, Connect)
- **Dev B — Speed Layer** (Faust, calcul temps réel)
- **Dev C — Serving & Dashboard** (Postgres, intégration batch, UI)

## Graphe de dépendances

```mermaid
flowchart TD
    T01[T0.1 Infra Kafka+SchemaRegistry — Dev A] --> T02[T1.1 Producer citybikes → Kafka — Dev A]
    T01 --> T03[T1.2 Kafka Connect S3 Sink — Dev A]
    T05[T0.2 Infra Postgres/Timescale — Dev C] --> T06[T3.1 Schéma tables serving — Dev C]
    T02 --> T07[T2.1 Agent Faust: fenêtre 5min — Dev B]
    T07 --> T08[T2.2 Topic critical + alertes — Dev B]
    T06 --> T09[T2.3 Upsert Faust → Postgres — Dev B]
    T07 --> T09
    T06 --> T10[T3.2 Tâche Airflow gold_to_postgres — Dev C]
    T03 --> T11[T3.3 Non-régression bronze inchangé — Dev C]
    T09 --> T12[T4.1 Dashboard CityBikes → requêtes Postgres — Dev C]
    T10 --> T12
    T12 --> T13[T5.1 Tests bout-en-bout — A+B+C]
    T08 --> T13
```

## Phase 0 — Infra (bloquante, à livrer en premier, en parallèle)

| ID | Tâche | Owner | Dépend de | Définition de "fini" |
|---|---|---|---|---|
| T0.1 | Ajouter Kafka + Schema Registry dans `docker-compose.yml` (mode KRaft, pas de ZooKeeper) | **Dev A** | — | `docker compose up` démarre Kafka, topic créable via CLI |
| T0.2 | Ajouter Postgres serving (+ extension TimescaleDB) dans `docker-compose.yml`, réseau séparé de la DB Airflow | **Dev C** | — | Service up, connexion possible depuis dashboard et depuis un futur job Airflow |

Ces deux tâches sont indépendantes entre elles → démarrage en parallèle dès le lancement du sprint.

## Phase 1 — Ingestion (Dev A)

| ID | Tâche | Dépend de | Livrable |
|---|---|---|---|
| T1.1 | Remplacer `streaming_bikes/collect_bikes_data.py` par un producer Kafka (topic `citybikes.raw`, schéma Avro déclaré dans Schema Registry) | T0.1 | Producer qui poll l'API CityBikes et publie sur Kafka au lieu d'upload S3 direct |
| T1.2 | Configurer Kafka Connect (S3 Sink Connector) : `citybikes.raw` → `bronze/city-bike/...` (même arborescence qu'aujourd'hui) | T0.1 | Bronze S3 alimenté automatiquement, DAG `citybikes_bronze_silver_gold` continue de fonctionner sans modification côté bronze→silver→gold |

## Phase 2 — Speed layer (Dev B)

| ID | Tâche | Dépend de | Livrable |
|---|---|---|---|
| T2.1 | Agent Faust : consomme `citybikes.raw`, fenêtre tumbling 5 min, calcule `load_factor` par station (réutilise la logique de `compute_gold_metrics`) | T1.1 | Service `speed_citybikes/` qui tourne en continu (hors Airflow) |
| T2.2 | Détection stations critiques (>90% chargé ou <2 vélos) → publication topic `citybikes.critical` | T2.1 | Topic alimenté en temps réel, vérifiable via `kafka-console-consumer` |
| T2.3 | Upsert des résultats Faust dans `serving_station_metrics` (Postgres) | T2.1, T3.1 | Table Postgres mise à jour toutes les ~5 min sans intervention batch |

## Phase 3 — Serving & intégration batch (Dev C)

| ID | Tâche | Dépend de | Livrable |
|---|---|---|---|
| T3.1 | Schéma Postgres : `serving_station_metrics` (vue speed) + `serving_gold_metrics` (vue batch) | T0.2 | Migration SQL versionnée (dossier `serving/migrations/`) |
| T3.2 | Nouvelle tâche Airflow `gold_to_postgres` en fin de DAG `citybikes_bronze_silver_gold` : écrit les Parquet gold dans `serving_gold_metrics` | T3.1 | Tâche visible dans le DAG existant, n'affecte pas les tâches bronze/silver/gold actuelles |
| T3.3 | Vérification non-régression : DAGs `weather_batch_pipeline` et `iot_pollution_pipeline` restent strictement inchangés (pas de couche speed pour ces flux) | T1.2 | Les deux DAGs tournent sans modification, documenté dans le doc archi pourquoi ils restent hors périmètre |

**T3.2 — implémentation :**
- Nouvelle tâche `gold_to_postgres` dans `dags/citybikes_velov_pipeline.py`, câblée `gold >> pg >> fin` (avant `finalize_run`, `trigger_rule=ALL_DONE` inchangé).
- Reconstruit les 5 clés S3 gold via `_build_gold_key` (déterministe sur `execution_ts`, même fonction que `compute_gold_metrics`) plutôt que de dépendre d'un XCom — zéro modification des tâches bronze/silver/gold existantes.
- Upsert générique via `common/serving_postgres.py` (même pattern connexion/`executemany`/`ON CONFLICT` que `speed_citybikes/postgres_sink.py`), clé `(metric_name, dimension_key)` — `dimension_key` = `city:station_id` pour `usage_by_station`/`critical_stations`, `city` pour `city_supply`/`geo_balance`, heure ISO pour `hourly_usage`.
- `psycopg2-binary` ajouté à `requirements.txt` (image Airflow).
- Gold manquant (clé introuvable) : logué en warning, ignoré, ne fait pas échouer la tâche — cohérent avec la tolérance déjà présente dans `finalize_run`.

**T3.3 — preuve de vérification :**
1. `git diff --stat dags/weather_batch_pipeline.py dags/iot_pollution_pipeline.py` → vide, aucune ligne modifiée.
2. `kafka/connect/citybikes-s3-sink.json` : `topics: citybikes.raw` → `topics.dir: bronze/city-bike` uniquement ; aucun recouvrement avec `bronze/batch_weather` (weather) ni `bronze/iot_pollution` (IOT), confirmé par grep des `BRONZE_PREFIX` de chaque DAG.
3. `airflow-scheduler` ne dépend que de `airflow-init` dans `docker-compose.yml` (`depends_on`) — aucun service Kafka/Postgres-serving sur sa chaîne de démarrage, pas de risque de blocage au boot pour les DAGs batch existants.
4. Justification "pourquoi hors périmètre" : [architecture-big-data.md §2](./architecture-big-data.md#2-principe--ne-pas-streamer-ce-qui-na-pas-besoin-de-lêtre).

## Phase 4 — Dashboard (Dev C)

| ID | Tâche | Dépend de | Livrable |
|---|---|---|---|
| T4.1 | Refactor `dashboard/app.py` module CityBikes : requêtes SQL Postgres au lieu de list/download S3 Parquet | T2.3, T3.2 | Onglet CityBikes du dashboard alimenté par Postgres, temps de chargement mesurablement plus rapide |
| T4.2 | Modules Météo et IOT Pollution : aucun changement (restent en lecture S3 directe) | — | Non-régression visuelle confirmée |

## Phase 5 — Transverse (tous)

| ID | Tâche | Dépend de | Owner |
|---|---|---|---|
| T5.1 | Mise à jour `AGENTS.md` (nouvelles variables d'env Kafka/Postgres, ports, workspace facts) | chacun sur sa partie | A+B+C |
| T5.2 | Test bout-en-bout : API → Kafka → Faust → Postgres → Dashboard, + vérification que le batch Airflow corrige bien les données en cas de retard/erreur | T4.1, T2.2 | A+B+C ensemble, en dernier |

## Suivi recommandé

Board à 3 colonnes par dev + colonne commune :

```
Backlog → En cours → Revue (PR) → Done
```

- Ordonner les tickets par ID (T0.x avant T1.x avant T2.x, etc.) : l'ID encode déjà la dépendance.
- Dev A et Dev C démarrent en même temps (T0.1 / T0.2, aucune dépendance mutuelle).
- Dev B reste bloqué jusqu'à T1.1 (Dev A) **et** T3.1 (Dev C) — à prévenir en amont pour qu'il prépare la logique métier Faust (portable depuis `compute_gold_metrics`) pendant l'attente, sans être bloqué sur l'infra.
- T5.2 est le seul ticket à 3 owners : ne pas le démarrer avant que T4.1 et T2.2 soient tous deux en "Revue".
