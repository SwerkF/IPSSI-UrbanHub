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
