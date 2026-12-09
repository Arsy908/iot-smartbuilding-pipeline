-- Migrasi idempotent untuk database yang sudah terinisialisasi pada Tahap 1:
-- menyamakan tabel realtime.alerts agar mendukung UPSERT per (sensor_id, metric, window_start).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'realtime'
          AND table_name = 'alerts'
          AND column_name = 'event_ts'
    ) THEN
        ALTER TABLE realtime.alerts RENAME COLUMN event_ts TO window_start;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'uq_alerts_sensor_metric_window'
    ) THEN
        ALTER TABLE realtime.alerts
            ADD CONSTRAINT uq_alerts_sensor_metric_window
            UNIQUE (sensor_id, metric, window_start);
    END IF;
END $$;
