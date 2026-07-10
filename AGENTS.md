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
