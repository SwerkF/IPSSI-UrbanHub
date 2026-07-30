CREATE TABLE IF NOT EXISTS serving_station_metrics (
    city             TEXT NOT NULL,
    station_id       TEXT NOT NULL,
    station_name     TEXT,
    latitude         DOUBLE PRECISION,
    longitude        DOUBLE PRECISION,
    bikes_available  INTEGER NOT NULL DEFAULT 0,
    free_slots       INTEGER NOT NULL DEFAULT 0,
    capacity         INTEGER GENERATED ALWAYS AS (bikes_available + free_slots) STORED,
    load_factor      DOUBLE PRECISION,
    is_critical      BOOLEAN NOT NULL DEFAULT FALSE,
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, station_id)
);

CREATE INDEX IF NOT EXISTS idx_serving_station_metrics_city
    ON serving_station_metrics (city);

CREATE INDEX IF NOT EXISTS idx_serving_station_metrics_critical
    ON serving_station_metrics (is_critical)
    WHERE is_critical;
