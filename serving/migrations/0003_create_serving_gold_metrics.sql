-- Vue "batch layer" (T3.2, Airflow) : dernière valeur connue de chaque métrique
-- gold (usage_by_station, city_supply, hourly_usage, geo_balance,
-- critical_stations — cf. dags/citybikes_velov_pipeline.py::compute_gold_metrics).
--
-- Les 5 métriques gold n'ont pas la même dimensionnalité (par station, par ville,
-- par heure, globale...). Plutôt que 5 tables ou des colonnes de dimension
-- nullable (piège : NULL n'est jamais égal à NULL, casse l'upsert ON CONFLICT),
-- la table est générique : `dimension_key` est la clé métier construite par
-- l'écrivain (T3.2) — ex. station_id pour usage_by_station, city pour
-- city_supply, heure ISO pour hourly_usage, '' si la métrique est globale.
-- city / station_id / station_name / metric_hour restent en colonnes pour filtrer
-- facilement depuis le dashboard, mais ne participent pas à la clé d'upsert.

CREATE TABLE IF NOT EXISTS serving_gold_metrics (
    id             BIGSERIAL PRIMARY KEY,
    metric_name    TEXT NOT NULL,
    dimension_key  TEXT NOT NULL,
    city           TEXT,
    station_id     TEXT,
    station_name   TEXT,
    metric_hour    TIMESTAMPTZ,
    payload        JSONB NOT NULL,
    execution_ts   TIMESTAMPTZ NOT NULL,
    computed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (metric_name, dimension_key)
);

CREATE INDEX IF NOT EXISTS idx_serving_gold_metrics_metric_name
    ON serving_gold_metrics (metric_name);

CREATE INDEX IF NOT EXISTS idx_serving_gold_metrics_city
    ON serving_gold_metrics (city);

CREATE INDEX IF NOT EXISTS idx_serving_gold_metrics_hour
    ON serving_gold_metrics (metric_hour);

-- Upsert attendu côté tâche Airflow gold_to_postgres (T3.2), à titre de référence :
-- INSERT INTO serving_gold_metrics (metric_name, dimension_key, city, station_id,
--     station_name, metric_hour, payload, execution_ts)
-- VALUES (...)
-- ON CONFLICT (metric_name, dimension_key) DO UPDATE SET
--     payload = EXCLUDED.payload,
--     execution_ts = EXCLUDED.execution_ts,
--     computed_at = now();
