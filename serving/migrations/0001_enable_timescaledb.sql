-- Active l'extension TimescaleDB sur la base serving (raison du choix de l'image
-- timescale/timescaledb dans docker-compose.yml : continuous aggregates / retention
-- sur les métriques temporelles, cf. docs/architecture-big-data.md §4.3).
CREATE EXTENSION IF NOT EXISTS timescaledb;
