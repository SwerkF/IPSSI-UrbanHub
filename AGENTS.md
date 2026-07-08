## Learned User Preferences

- Toujours répondre en français.
- Ne jamais utiliser de type assertions (`variable as Type`, `as unknown as any`, etc.).
- Toujours créer des enums et des interfaces explicites.
- Ne jamais placer d'imports inline dans les corps de fonctions ou les annotations.
- Branche git principale de l'utilisateur : `oliwer`.
- Shell est PowerShell (Windows) — ne pas utiliser la syntaxe bash `||` ; utiliser la syntaxe PowerShell équivalente.

## Learned Workspace Facts

- Projet data pipeline Python/Airflow orchestré via Docker Compose (LocalExecutor + Postgres).
- Deux DAGs actifs : `citybikes_bronze_silver_gold` (schedule `*/5 * * * *`, fetch API CityBikes → bronze → silver → gold) et `weather_batch_pipeline` (schedule `@yearly`, NOAA ISD → bronze → silver → gold météo).
- Le DAG `citybikes_bronze_silver_gold` fetch directement l'API `https://api.citybik.es/v2/networks` ; le cron séparé `streaming_bikes/` est désormais redondant.
- Villes couvertes : Lyon (velov), Paris (velib), Marseille (le-velo), Strasbourg (velhop), Lille (vlille), Bordeaux (v3-bordeaux), Rennes (le-velo-star).
- Le stockage S3 utilise Garage (compatible S3, non AWS) : endpoint `https://s3.kreio.fr`, région `garage`.
- Les variables d'environnement S3 sont : `IPSSI_S3_ENDPOINT`, `IPSSI_S3_ACCESS_KEY`, `IPSSI_S3_SECRET_KEY`, `IPSSI_S3_BUCKET`, `IPSSI_S3_REGION`.
- Le bucket S3 s'appelle `ipssi-datalake`, structuré en couches bronze / silver / gold.
- Chemins CityBike — bronze : `bronze/city-bike/<Ville>/<YYYY>/<MM>/<DD>/bikes_<YYYYMMDD_HHMMSS>.json` ; silver : `silver/city-bike/<Ville>/<YYYY>/<MM>/<DD>/<HH>/<MM>/stations.parquet` ; gold : `gold/city-bike/<metric>/<YYYY>/<MM>/<DD>/<HH>/<MM>.parquet`.
- Chemins météo — silver : `silver/batch_weather/<station_id>/<YYYY>/<MM>/data.parquet` ; gold : `gold/batch_weather/<metric>.parquet` (fichier unique écrasé à chaque run).
- Dashboard Streamlit (port 8501) intégré dans docker-compose comme service `dashboard` ; modules : CityBike (temps réel) et Météo (historique NOAA).
- Les utilitaires communs se trouvent dans `common/` à la racine du projet, monté dans Docker à `/opt/airflow/common`.
- Le gestionnaire de paquets de l'utilisateur est `bun`, mais ce projet Python n'utilise pas bun (Docker + pip/requirements.txt).
