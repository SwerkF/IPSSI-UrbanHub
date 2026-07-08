## Learned User Preferences

- Toujours répondre en français.
- Ne jamais utiliser de type assertions (`variable as Type`, `as unknown as any`, etc.).
- Toujours créer des enums et des interfaces explicites.
- Ne jamais placer d'imports inline dans les corps de fonctions ou les annotations.

## Learned Workspace Facts

- Projet data pipeline Python/Airflow orchestré via Docker Compose (LocalExecutor + Postgres).
- Airflow tourne dans Docker ; le schedule du DAG principal est toutes les 5 minutes (`*/5 * * * *`).
- Le stockage S3 utilise Garage (compatible S3, non AWS) : endpoint `https://s3.kreio.fr`, région `garage`.
- Les variables d'environnement S3 sont : `IPSSI_S3_ENDPOINT`, `IPSSI_S3_ACCESS_KEY`, `IPSSI_S3_SECRET_KEY`, `IPSSI_S3_BUCKET`, `IPSSI_S3_REGION`.
- Le bucket S3 s'appelle `ipssi-datalake`, structuré en couches bronze / silver / gold.
- Chemin bronze : `bronze/city-bike/<Ville>/<YYYY>/<MM>/<DD>/bikes_<YYYYMMDD_HHMMSS>.json`.
- Le DAG ne doit **pas** appeler d'API externes ; un cron séparé gère le fetch et dépose les données en bronze S3.
- Les utilitaires communs se trouvent dans `common/` à la racine du projet, monté dans Docker à `/opt/airflow/common`.
- Le gestionnaire de paquets de l'utilisateur est `bun`, mais ce projet Python n'utilise pas bun (Docker + pip/requirements.txt).
