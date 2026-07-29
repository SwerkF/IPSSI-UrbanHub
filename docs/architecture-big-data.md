# UrbanHub — Architecture Big Data cible (Lambda) et justification des choix technologiques

## 1. Rappel du besoin

La consigne demande une architecture **Data Lake** structurée en trois couches distinctes (architecture Lambda) :

- **Couche Batch** : traitement exhaustif et rejouable de l'historique complet.
- **Couche Speed / Stream** : traitement faible latence des données en cours d'arrivée.
- **Couche Serving** : magasin(s) interrogeables qui fusionnent les vues batch et speed pour les consommateurs (dashboard, API, analyses).

L'existant UrbanHub couvre bien la collecte et le stockage en data lake (bronze/silver/gold sur Garage S3), mais :

- Il n'y a **aucune couche speed** : tous les flux sont des batches planifiés (Airflow, cron 5 min / 1 h / 1 an), pas de traitement événementiel continu.
- Il n'y a **pas de couche serving** : le dashboard Streamlit lit directement les fichiers Parquet du gold layer sur S3 (list + download à chaque requête), ce qui n'est pas un magasin de service.
- Aucun choix technologique n'est documenté ni justifié face aux alternatives.

Ce document propose une cible concrète et documente **pourquoi** chaque brique a été retenue plutôt qu'une autre.

## 2. Principe : ne pas streamer ce qui n'a pas besoin de l'être

Les trois flux existants n'ont pas la même vélocité ni la même latence source :

| Flux | Fréquence source réelle | Traitement adapté |
|---|---|---|
| CityBikes (vélos en libre-service) | quasi temps réel (API rafraîchie en continu) | **Candidat naturel pour la couche speed** |
| IOT Pollution (OpenAQ) | capteurs publiés avec 24-72 h de retard | **Batch uniquement** — un pipeline streaming serait inutile, la donnée est déjà "en retard" à la source |
| Météo (NOAA) | historique annuel | **Batch uniquement**, aucune justification à un traitement temps réel |

Appliquer Kafka/streaming partout serait un mauvais choix technologique : la justification d'une techno doit aussi couvrir *quand ne pas l'utiliser*. Seul CityBikes migre vers une architecture Lambda complète ; pollution et météo restent en pur batch (Airflow, inchangé).

## 3. Architecture cible (flux CityBikes)

```mermaid
flowchart LR
    subgraph Collecte
        API[API CityBikes]
    end

    subgraph Ingestion
        PROD[Producer Python] -->|Avro + Schema Registry| KAFKA[(Kafka topic\ncitybikes.raw)]
    end

    subgraph "Couche Batch (Airflow, inchangé)"
        KAFKA -->|Kafka Connect S3 Sink| BRONZE[(S3 bronze)]
        BRONZE --> SILVER[(S3 silver)]
        SILVER --> GOLDBATCH[(S3 gold\nrecalcul historique)]
    end

    subgraph "Couche Speed (nouveau)"
        KAFKA --> FAUST[Faust stream agent\nfenêtre 5 min]
        FAUST --> CRITICAL[topic citybikes.critical\nalertes stations]
    end

    subgraph "Couche Serving (nouveau)"
        GOLDBATCH --> PG[(PostgreSQL / TimescaleDB)]
        FAUST --> PG
        CRITICAL --> PG
    end

    API --> PROD
    PG --> DASH[Dashboard Streamlit]
```

Principe Lambda respecté : la couche speed donne une vue **rapide et approximative** (fenêtres 5 min), la couche batch recalcule la **vue exacte** en différé (correction d'erreurs, retards, réconciliation) ; la couche serving fusionne les deux dans les mêmes tables Postgres, le dashboard ne lit plus jamais S3 directement.

## 4. Comparatif technologique et justification

### 4.1 Message broker — Kafka

| Option | Retenue | Pourquoi |
|---|---|---|
| **Apache Kafka** | ✅ | Standard de facto, écosystème Kafka Connect (sink S3 direct, pas de code custom à maintenir) + Schema Registry pour figer le contrat de données entre producer et consumers. Découple l'ingestion des deux couches (batch et speed) : un seul point d'écriture, plusieurs lecteurs indépendants — exactement le rôle du hub Kafka dans l'architecture Lambda de référence. |
| Redpanda | ❌ (mais compatible) | API Kafka-compatible, plus léger (pas de ZooKeeper, pas de JVM), pertinent si l'équipe veut réduire l'empreinte ops. Retenu comme option de repli, pas de réécriture de code nécessaire si migration plus tard. |
| RabbitMQ | ❌ | Conçu pour la messagerie transactionnelle (queues), pas pour le replay/retention de flux ni le fan-out multi-consommateurs à haut débit qu'exige une architecture Lambda. |
| Pulsar | ❌ | Fonctionnellement proche de Kafka mais écosystème et communauté plus restreints ; pas de gain concret pour la volumétrie du projet (7 villes, quelques milliers de stations). |

### 4.2 Traitement stream — Faust (plutôt que Spark Streaming / Flink)

| Option | Retenue | Pourquoi |
|---|---|---|
| **Faust** (lib Python, style Kafka Streams) | ✅ | L'équipe est 100% Python (Airflow, pandas, boto3). Faust s'intègre sans JVM, sans cluster à opérer, réutilise directement la logique métier déjà écrite en Python (`load_factor`, seuils critiques). Coût d'exploitation minimal, cohérent avec la taille du projet. |
| Spark Structured Streaming | ❌ | Puissant et scalable, mais impose un cluster Spark (JVM, ops supplémentaires) pour un volume qui ne le justifie pas ici. À reconsidérer si la couche batch migre elle-même vers Spark (mutualisation moteur batch+speed). |
| Apache Flink | ❌ | Best-in-class pour la latence et le state management avancé, mais complexité de déploiement/apprentissage disproportionnée face au besoin (fenêtrage simple 5 min, pas de traitement d'état complexe). |
| ksqlDB | ❌ (alternative documentée) | Permet du SQL déclaratif sur les topics Kafka sans code — séduisant pédagogiquement (cf. sujet suggéré dans la consigne meetup), mais moins flexible que du code Python pour réutiliser la logique métier déjà existante dans les DAGs Airflow. |

### 4.3 Serving — PostgreSQL (+ extension TimescaleDB)

| Option | Retenue | Pourquoi |
|---|---|---|
| **PostgreSQL** | ✅ | Déjà déployé (backend Airflow), l'équipe le connaît, requêtage SQL relationnel simple pour le dashboard, transactions ACID pour les upserts speed-layer. TimescaleDB (extension) apporte la rétention/compaction automatique et les continuous aggregates adaptés aux séries temporelles (métriques 5 min), sans changer de moteur. |
| Cassandra | ❌ | Excellent pour écriture massive distribuée (cf. schéma Hydre de référence), mais surdimensionné pour quelques milliers de lignes/5 min ; complexité opérationnelle (modélisation par requête, pas de jointures) non justifiée ici. |
| Elasticsearch | ❌ | Pertinent pour recherche full-text/géo, pas pour des agrégats numériques simples — le dashboard fait des group-by/moyennes, pas de recherche textuelle. |
| Neo4j | ❌ | Utile si l'on modélisait des relations (ex. flux de déplacement entre stations), hors périmètre actuel. À garder en tête si une feature "trajets probables" apparaît. |

### 4.4 Format de sérialisation — Avro (ingestion) / Parquet (analytique), inchangé sur le reste

| Option | Retenue | Pourquoi |
|---|---|---|
| **Avro** (nouveau, sur le topic Kafka bronze) | ✅ pour le flux Kafka | Écriture ligne par ligne fréquente, schéma versionné via Schema Registry, compact pour le transport réseau — pattern standard pour les topics Kafka. |
| **Parquet** (existant, silver/gold) | ✅ inchangé | Format colonnaire, optimal pour les lectures analytiques agrégées (group-by, moyennes) qu'effectuent déjà les DAGs et qu'effectuera le batch layer. |
| ORC | ❌ | Équivalent à Parquet mais écosystème Python (pyarrow/pandas) moins mature ; aucun gain pour ce projet. |
| JSON (bronze actuel) | conservé en fallback | Conservé pour les flux IOT/météo qui restent en pur batch low-frequency ; le gain de Avro/Parquet ne se justifie que là où le volume/fréquence est élevé (CityBikes). |

### 4.5 Compute batch — pandas/pyarrow conservé (pas de Spark)

Volumétrie actuelle : 7 villes × quelques centaines de stations × 1 run/5 min = largement sous la limite mémoire d'un nœud unique. Migrer vers Spark ajouterait un cluster à opérer sans bénéfice mesurable. **Seuil de bascule documenté** : si un run silver→gold dépasse la RAM disponible du worker Airflow (ordre de grandeur : fichiers > quelques Go ou > 10M lignes), migrer le calcul batch vers Spark (et unifier avec la couche speed via Spark Structured Streaming à ce moment-là).

### 4.6 Stockage objet — Garage (inchangé), Orchestrateur — Airflow (inchangé)

- **Garage** : object store S3-compatible, Rust, faible empreinte ressources, pensé pour petits clusters/self-hosting — cohérent avec un projet étudiant auto-hébergé. MinIO aurait été un choix équivalent ; Ceph est disproportionné pour le volume manipulé.
- **Airflow** : déjà en place, orchestration cron déclarative adaptée au batch. Limite assumée : Airflow n'est pas fait pour orchestrer du traitement continu, d'où la nécessité d'un service Faust séparé (long-running, hors du modèle DAG) pour la couche speed.

## 5. Ce qui change concrètement dans le repo

1. `streaming_bikes/` → devient le **producer Kafka** (remplace le polling direct + upload S3 par un `producer.send()` vers `citybikes.raw`).
2. Nouveau service `speed_citybikes/` (agent Faust) : consomme `citybikes.raw`, calcule `load_factor` par fenêtre 5 min, upsert dans Postgres, publie sur `citybikes.critical` si seuil dépassé.
3. Kafka Connect (S3 Sink Connector) remplace l'upload bronze manuel : consomme `citybikes.raw` → écrit dans `bronze/city-bike/...` (même chemin qu'aujourd'hui, aucun changement côté DAG Airflow bronze→silver→gold).
4. Nouveau service Postgres (+ TimescaleDB) dans `docker-compose.yml`, tables `serving_station_metrics` (vue speed) et `serving_gold_metrics` (vue batch), alimentées respectivement par Faust et par une tâche Airflow finale `gold_to_postgres`.
5. `dashboard/app.py` : requêtage Postgres au lieu de list/download S3 pour CityBikes ; IOT pollution et météo restent en lecture S3 (pas de couche speed pour ces flux, inutile de les migrer).

Migration incrémentale, aucun DAG existant cassé : IOT et météo ne bougent pas, seul le flux CityBikes gagne sa couche speed + serving.
