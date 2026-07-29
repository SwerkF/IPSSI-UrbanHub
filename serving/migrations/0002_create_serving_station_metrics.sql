-- Vue "speed layer" (T2.3, Faust) : état courant par station, upserté à chaque
-- fenêtre (~5 min). Une seule ligne par (city, station_id) : ce n'est pas un
-- historique, l'historique reste dans le topic Kafka et dans le gold S3 recalculé
-- par le batch. Cf. docs/architecture-big-data.md §3.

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

-- Upsert attendu côté Faust (T2.3), à titre de référence :
-- INSERT INTO serving_station_metrics (city, station_id, station_name, latitude,
--     longitude, bikes_available, free_slots, load_factor, is_critical,
--     window_start, window_end, updated_at)
-- VALUES (...)
-- ON CONFLICT (city, station_id) DO UPDATE SET
--     station_name = EXCLUDED.station_name,
--     bikes_available = EXCLUDED.bikes_available,
--     free_slots = EXCLUDED.free_slots,
--     load_factor = EXCLUDED.load_factor,
--     is_critical = EXCLUDED.is_critical,
--     window_start = EXCLUDED.window_start,
--     window_end = EXCLUDED.window_end,
--     updated_at = EXCLUDED.updated_at;
