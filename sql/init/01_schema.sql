-- =============================================================================
--  SmartBuilding IoT - Skema Database (dijalankan otomatis saat volume kosong)
--  Schema:
--    realtime : hasil stream processing (agregat per menit, alert)
--    dwh      : data warehouse - star schema hasil batch ETL
--    ops      : metadata operasional (data quality, audit pipeline)
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS realtime;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------------------
-- DIMENSIONS
-- ---------------------------------------------------------------------------
CREATE TABLE dwh.dim_location (
    location_key  SERIAL PRIMARY KEY,
    room_id       VARCHAR(10)  NOT NULL UNIQUE,
    room_name     VARCHAR(100) NOT NULL,
    room_type     VARCHAR(30)  NOT NULL,
    floor         SMALLINT     NOT NULL,
    building      VARCHAR(50)  NOT NULL DEFAULT 'Gedung Teknik Komputer',
    capacity      SMALLINT     NOT NULL,
    area_m2       NUMERIC(6,1) NOT NULL
);

CREATE TABLE dwh.dim_sensor (
    sensor_key    SERIAL PRIMARY KEY,
    sensor_id     VARCHAR(10) NOT NULL UNIQUE,
    location_key  INT NOT NULL REFERENCES dwh.dim_location(location_key),
    device_model  VARCHAR(50) NOT NULL DEFAULT 'ESP32-EnvSense-v2',
    installed_at  DATE        NOT NULL DEFAULT DATE '2026-01-15',
    is_active     BOOLEAN     NOT NULL DEFAULT TRUE
);

CREATE TABLE dwh.dim_time (
    time_key        INT PRIMARY KEY,          -- format YYYYMMDDHH (WIB)
    ts_hour         TIMESTAMP NOT NULL UNIQUE, -- awal jam (WIB)
    date            DATE      NOT NULL,
    year            SMALLINT  NOT NULL,
    month           SMALLINT  NOT NULL,
    day             SMALLINT  NOT NULL,
    hour            SMALLINT  NOT NULL,
    day_of_week     SMALLINT  NOT NULL,       -- 1=Senin ... 7=Minggu
    day_name        VARCHAR(10) NOT NULL,
    is_weekend      BOOLEAN   NOT NULL,
    is_office_hour  BOOLEAN   NOT NULL        -- Senin-Jumat 07:00-17:00
);

-- ---------------------------------------------------------------------------
-- FACTS (gold layer, diisi oleh batch ETL)
-- ---------------------------------------------------------------------------
CREATE TABLE dwh.fact_sensor_hourly (
    time_key        INT NOT NULL REFERENCES dwh.dim_time(time_key),
    sensor_key      INT NOT NULL REFERENCES dwh.dim_sensor(sensor_key),
    location_key    INT NOT NULL REFERENCES dwh.dim_location(location_key),
    avg_temperature NUMERIC(5,2), min_temperature NUMERIC(5,2), max_temperature NUMERIC(5,2),
    avg_humidity    NUMERIC(5,2),
    avg_co2         NUMERIC(7,1), max_co2 NUMERIC(7,1),
    avg_pm25        NUMERIC(6,1), max_pm25 NUMERIC(6,1),
    avg_light       NUMERIC(7,1),
    min_battery     NUMERIC(5,2),
    n_readings      INT NOT NULL,
    n_rejected      INT NOT NULL DEFAULT 0,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (time_key, sensor_key)
);

CREATE TABLE dwh.fact_weather_hourly (
    time_key          INT PRIMARY KEY REFERENCES dwh.dim_time(time_key),
    outdoor_temp      NUMERIC(5,2),
    outdoor_humidity  NUMERIC(5,2),
    precipitation_mm  NUMERIC(6,2),
    wind_speed_kmh    NUMERIC(6,2),
    source            VARCHAR(30) NOT NULL DEFAULT 'open-meteo',
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- REALTIME (diisi oleh Spark Structured Streaming)
-- ---------------------------------------------------------------------------
CREATE TABLE realtime.sensor_agg_1m (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    sensor_id       VARCHAR(10) NOT NULL,
    room_id         VARCHAR(10) NOT NULL,
    avg_temperature NUMERIC(5,2),
    max_temperature NUMERIC(5,2),
    avg_humidity    NUMERIC(5,2),
    avg_co2         NUMERIC(7,1),
    max_co2         NUMERIC(7,1),
    avg_pm25        NUMERIC(6,1),
    avg_light       NUMERIC(7,1),
    n_readings      INT NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, sensor_id)
);
CREATE INDEX idx_agg1m_room_time ON realtime.sensor_agg_1m (room_id, window_start DESC);

CREATE TABLE realtime.alerts (
    alert_id     BIGSERIAL PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    sensor_id    VARCHAR(10) NOT NULL,
    room_id      VARCHAR(10) NOT NULL,
    metric       VARCHAR(20) NOT NULL,
    value        NUMERIC(8,2) NOT NULL,
    threshold    NUMERIC(8,2) NOT NULL,
    severity     VARCHAR(10) NOT NULL CHECK (severity IN ('WARNING','CRITICAL')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_alerts_sensor_metric_window UNIQUE (sensor_id, metric, window_start)
);
CREATE INDEX idx_alerts_time ON realtime.alerts (window_start DESC);

-- ---------------------------------------------------------------------------
-- OPS (data quality & audit)
-- ---------------------------------------------------------------------------
CREATE TABLE ops.dq_report (
    id            BIGSERIAL PRIMARY KEY,
    run_id        VARCHAR(100) NOT NULL,
    run_ts        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    layer         VARCHAR(20)  NOT NULL,   -- stream / batch
    dataset       VARCHAR(50)  NOT NULL,
    rule_name     VARCHAR(60)  NOT NULL,
    total_rows    BIGINT       NOT NULL,
    failed_rows   BIGINT       NOT NULL,
    pass_rate     NUMERIC(6,3) NOT NULL,
    threshold     NUMERIC(6,3) NOT NULL DEFAULT 0.9,
    status        VARCHAR(10)  NOT NULL CHECK (status IN ('PASS','WARN','FAIL'))
);
CREATE INDEX idx_dq_run ON ops.dq_report (run_ts DESC);

CREATE TABLE ops.pipeline_runs (
    id           BIGSERIAL PRIMARY KEY,
    run_id       VARCHAR(100) NOT NULL,
    pipeline     VARCHAR(60)  NOT NULL,
    task         VARCHAR(60)  NOT NULL,
    status       VARCHAR(10)  NOT NULL CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    rows_in      BIGINT,
    rows_out     BIGINT,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    message      TEXT
);

-- ---------------------------------------------------------------------------
-- SEED DATA: master data lokasi & sensor (harus sama dengan simulator)
-- ---------------------------------------------------------------------------
INSERT INTO dwh.dim_location (room_id, room_name, room_type, floor, capacity, area_m2) VALUES
 ('R101', 'Ruang Kelas 101',      'classroom',   1, 40, 72.0),
 ('R102', 'Lab Komputer 102',     'laboratory',  1, 30, 64.0),
 ('R201', 'Ruang Dosen 201',      'office',      2, 15, 48.0),
 ('R202', 'Ruang Rapat 202',      'meeting',     2, 20, 36.0),
 ('R301', 'Ruang Server 301',     'server_room', 3,  0, 24.0);

-- 4 sensor per ruangan: S01-S04 -> R101, S05-S08 -> R102, dst.
INSERT INTO dwh.dim_sensor (sensor_id, location_key)
SELECT 'S' || lpad(n::text, 2, '0'),
       (SELECT location_key FROM dwh.dim_location
         WHERE room_id = (ARRAY['R101','R102','R201','R202','R301'])[((n - 1) / 4) + 1])
FROM generate_series(1, 20) AS n;

-- Dimensi waktu per jam untuk 2026-2027
INSERT INTO dwh.dim_time
SELECT to_char(ts, 'YYYYMMDDHH24')::int,
       ts,
       ts::date,
       EXTRACT(YEAR FROM ts), EXTRACT(MONTH FROM ts), EXTRACT(DAY FROM ts), EXTRACT(HOUR FROM ts),
       EXTRACT(ISODOW FROM ts),
       (ARRAY['Senin','Selasa','Rabu','Kamis','Jumat','Sabtu','Minggu'])[EXTRACT(ISODOW FROM ts)::int],
       EXTRACT(ISODOW FROM ts) IN (6, 7),
       EXTRACT(ISODOW FROM ts) < 6 AND EXTRACT(HOUR FROM ts) BETWEEN 7 AND 16
FROM generate_series(TIMESTAMP '2026-01-01 00:00', TIMESTAMP '2027-12-31 23:00', INTERVAL '1 hour') AS ts;
