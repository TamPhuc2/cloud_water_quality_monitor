-- ============================================================
-- Water Quality Cloud Monitoring Schema (PostgreSQL 16 / Neon)
-- Supports Seminar MVP (idempotent streaming ingestion & alerts)
-- and BTL (pipeline_runs tracking & station summary SQL View).
-- ============================================================

CREATE TABLE IF NOT EXISTS water_measurements (
    run_id           TEXT NOT NULL,
    event_id         TEXT NOT NULL,
    station_id       TEXT NOT NULL,
    station_name     TEXT NOT NULL,
    easting          DOUBLE PRECISION,
    northing         DOUBLE PRECISION,
    determinand      TEXT NOT NULL,
    determinand_code TEXT,
    result_qualifier TEXT,
    result_value     DOUBLE PRECISION NOT NULL,
    unit             TEXT,
    material_type    TEXT,
    is_compliance    BOOLEAN,
    alert_level      TEXT NOT NULL DEFAULT 'NORMAL',
    event_time       TIMESTAMPTZ NOT NULL,
    produced_at      TIMESTAMPTZ NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, event_id)
);

CREATE INDEX IF NOT EXISTS idx_wm_ingested_at
    ON water_measurements (ingested_at DESC);

CREATE INDEX IF NOT EXISTS idx_wm_run_det_event_time
    ON water_measurements (run_id, determinand, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_wm_station_det_event_time
    ON water_measurements (station_id, determinand, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_wm_run_alert_ingested
    ON water_measurements (run_id, alert_level, ingested_at DESC);


CREATE TABLE IF NOT EXISTS rejected_events (
    run_id       TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    station_id   TEXT,
    determinand  TEXT,
    reason       TEXT NOT NULL,
    raw_payload  JSONB,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, event_id)
);

CREATE INDEX IF NOT EXISTS idx_re_run_rejected_at
    ON rejected_events (run_id, rejected_at DESC);


CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          TEXT PRIMARY KEY,
    description     TEXT,
    consumer_mode   TEXT,
    batch_size      INTEGER,
    target_rate_eps DOUBLE PRECISION,
    planned_events  INTEGER,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at     TIMESTAMPTZ
);


CREATE OR REPLACE VIEW v_station_water_summary AS
SELECT
    station_id,
    MAX(station_name) AS station_name,
    COUNT(*)::bigint AS total_valid_samples,
    COUNT(*) FILTER (WHERE alert_level = 'WARNING')::bigint AS warning_count,
    COUNT(*) FILTER (WHERE alert_level = 'CRITICAL')::bigint AS critical_count,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'BOD ATU')::numeric, 3)::double precision AS avg_bod_atu,
    MAX(result_value) FILTER (WHERE determinand = 'BOD ATU') AS max_bod_atu,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'Ammonia(N)')::numeric, 3)::double precision AS avg_ammonia_n,
    MAX(result_value) FILTER (WHERE determinand = 'Ammonia(N)') AS max_ammonia_n,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'Sld Sus@105C')::numeric, 3)::double precision AS avg_suspended_solids,
    MAX(result_value) FILTER (WHERE determinand = 'Sld Sus@105C') AS max_suspended_solids,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'COD as O2')::numeric, 3)::double precision AS avg_cod,
    MAX(result_value) FILTER (WHERE determinand = 'COD as O2') AS max_cod,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'Phosphorus-P')::numeric, 3)::double precision AS avg_phosphorus_p,
    MAX(result_value) FILTER (WHERE determinand = 'Phosphorus-P') AS max_phosphorus_p,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'pH')::numeric, 3)::double precision AS avg_ph,
    ROUND(AVG(result_value) FILTER (WHERE determinand = 'Temp Water')::numeric, 3)::double precision AS avg_temp_water,
    MAX(event_time) AS latest_event_time,
    MAX(ingested_at) AS latest_ingested_at
FROM water_measurements
GROUP BY station_id;
