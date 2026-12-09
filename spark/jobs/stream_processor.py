"""
Spark Structured Streaming - SmartBuilding IoT
==============================================
Membaca topic Kafka `sensor.raw` dan menjalankan 3 streaming query:

 Q1 bronze_raw_to_lake  : simpan data MENTAH apa adanya ke data lake
                          s3a://iot-raw/sensor/dt=YYYY-MM-DD/hour=HH (Parquet)
 Q2 agg_1m_to_postgres  : cleaning -> validasi -> deduplikasi (watermark) ->
                          agregasi tumbling window 1 menit per sensor ->
                          UPSERT ke realtime.sensor_agg_1m + deteksi ALERT
                          (realtime.alerts & Kafka topic sensor.alerts)
 Q3 dq_monitor          : hitung metrik data quality per micro-batch ->
                          ops.dq_report; record yang ditolak -> quarantine
                          s3a://iot-raw/rejected/

Toleransi kegagalan:
 - checkpoint per query -> setelah restart, lanjut dari offset terakhir
 - sink PostgreSQL bersifat idempotent (UPSERT / delete-insert per batch_id)
   sehingga replay batch tidak menghasilkan duplikasi
 - bila sebuah query gagal, driver keluar (exit 1) dan Docker me-restart-nya
"""
import json
import logging
import sys
from datetime import datetime

from prometheus_client import Counter, Gauge, start_http_server
from psycopg2.extras import execute_values
from pyspark.sql import functions as F

from common import (KAFKA_BOOTSTRAP, RAW_BUCKET, build_spark, dq_status,
                    parse_raw_json, pg_conn, standardize)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [stream] %(message)s")
log = logging.getLogger("stream")

CHECKPOINT = "/opt/spark/checkpoints/stream"
TOPIC_IN = "sensor.raw"
TOPIC_ALERT = "sensor.alerts"

# Ambang batas alert berdasarkan rata-rata 1 menit: (warning, critical)
#   CO2  : ASHRAE - >1000 ppm ventilasi buruk
#   PM25 : WHO/ISPU - >55 tidak sehat, >150 sangat tidak sehat
ALERT_RULES = {
    "temperature": ("avg_temperature", 30.0, 33.0),
    "co2": ("avg_co2", 1000.0, 1500.0),
    "pm25": ("avg_pm25", 55.0, 150.0),
}
SERVER_ROOM = "R301"
SERVER_ROOM_TEMP = (25.0, 28.0)   # ruang server lebih ketat

# ---------------------------------------------------------------------------
# Prometheus metrics (di-scrape dari :8000/metrics)
# ---------------------------------------------------------------------------
G_INPUT_RATE = Gauge("stream_input_rows_per_second", "Laju data masuk", ["query"])
G_PROC_RATE = Gauge("stream_processed_rows_per_second", "Laju pemrosesan", ["query"])
G_BATCH_MS = Gauge("stream_batch_duration_ms", "Durasi micro-batch terakhir", ["query"])
G_BATCH_ROWS = Gauge("stream_batch_input_rows", "Jumlah baris micro-batch terakhir", ["query"])
G_ACTIVE = Gauge("stream_query_active", "1 bila query aktif", ["query"])
G_LATENCY = Gauge("stream_event_to_db_latency_seconds", "Selisih waktu event terbaru vs tersimpan di DB")
C_UPSERT = Counter("stream_agg_rows_upserted_total", "Baris agregat yang di-upsert")
C_ALERTS = Counter("stream_alerts_total", "Alert yang terdeteksi", ["metric", "severity"])
C_RECORDS = Counter("stream_records_total", "Record diperiksa DQ", ["result"])

spark = build_spark("iot-stream-processor")
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------------------
# Sumber: Kafka
# ---------------------------------------------------------------------------
def kafka_source():
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_IN)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20000)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("value").cast("string").alias("json"),
            F.col("timestamp").alias("kafka_ts"),
            "partition",
            "offset",
        )
    )


# ---------------------------------------------------------------------------
# Q1: Bronze - raw data ke data lake (tanpa transformasi isi)
# ---------------------------------------------------------------------------
def start_bronze():
    df = (
        kafka_source()
        .withColumn("dt", F.date_format("kafka_ts", "yyyy-MM-dd"))
        .withColumn("hour", F.date_format("kafka_ts", "HH"))
    )
    return (
        df.writeStream.queryName("bronze_raw_to_lake")
        .format("parquet")
        .option("path", f"{RAW_BUCKET}/sensor/")
        .option("checkpointLocation", f"{CHECKPOINT}/bronze")
        .partitionBy("dt", "hour")
        .trigger(processingTime="1 minute")
        .start()
    )


# ---------------------------------------------------------------------------
# Q2: Agregasi 1 menit + alert
# ---------------------------------------------------------------------------
AGG_UPSERT = """
INSERT INTO realtime.sensor_agg_1m
  (window_start, window_end, sensor_id, room_id, avg_temperature, max_temperature,
   avg_humidity, avg_co2, max_co2, avg_pm25, avg_light, n_readings)
VALUES %s
ON CONFLICT (window_start, sensor_id) DO UPDATE SET
  window_end = EXCLUDED.window_end,
  avg_temperature = EXCLUDED.avg_temperature, max_temperature = EXCLUDED.max_temperature,
  avg_humidity = EXCLUDED.avg_humidity, avg_co2 = EXCLUDED.avg_co2, max_co2 = EXCLUDED.max_co2,
  avg_pm25 = EXCLUDED.avg_pm25, avg_light = EXCLUDED.avg_light,
  n_readings = EXCLUDED.n_readings, processed_at = now()
"""

ALERT_UPSERT = """
INSERT INTO realtime.alerts (window_start, sensor_id, room_id, metric, value, threshold, severity)
VALUES %s
ON CONFLICT (sensor_id, metric, window_start) DO UPDATE SET
  value = EXCLUDED.value, threshold = EXCLUDED.threshold, severity = EXCLUDED.severity
"""


def r2(v):
    return None if v is None else round(float(v), 2)


def detect_alerts(row):
    alerts = []
    for metric, (col, warn, crit) in ALERT_RULES.items():
        if metric == "temperature" and row["room_id"] == SERVER_ROOM:
            warn, crit = SERVER_ROOM_TEMP
        value = row[col]
        if value is None or value <= warn:
            continue
        severity, threshold = ("CRITICAL", crit) if value > crit else ("WARNING", warn)
        alerts.append((row["window_start"], row["sensor_id"], row["room_id"], metric, r2(value), threshold, severity))
    return alerts


def upsert_agg(batch_df, batch_id):
    rows = batch_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "sensor_id", "room_id", "avg_temperature", "max_temperature", "avg_humidity",
        "avg_co2", "max_co2", "avg_pm25", "avg_light", "n_readings", "last_event_ts",
    ).collect()
    if not rows:
        return

    values, alerts = [], []
    for r in rows:
        values.append((
            r["window_start"], r["window_end"], r["sensor_id"], r["room_id"],
            r2(r["avg_temperature"]), r2(r["max_temperature"]), r2(r["avg_humidity"]),
            r2(r["avg_co2"]), r2(r["max_co2"]), r2(r["avg_pm25"]), r2(r["avg_light"]), int(r["n_readings"]),
        ))
        alerts.extend(detect_alerts(r))

    with pg_conn() as conn, conn.cursor() as cur:
        execute_values(cur, AGG_UPSERT, values)
        if alerts:
            execute_values(cur, ALERT_UPSERT, alerts)

    C_UPSERT.inc(len(values))
    latest = max(r["last_event_ts"] for r in rows)
    G_LATENCY.set(max(0.0, (datetime.utcnow() - latest).total_seconds()))

    if alerts:
        for a in alerts:
            C_ALERTS.labels(metric=a[3], severity=a[6]).inc()
        payload = [
            (f"{a[1]}|{a[3]}|{a[0].isoformat()}",
             json.dumps({"window_start": a[0].isoformat() + "Z", "sensor_id": a[1], "room_id": a[2],
                         "metric": a[3], "value": a[4], "threshold": a[5], "severity": a[6]}))
            for a in alerts
        ]
        (batch_df.sparkSession.createDataFrame(payload, "key string, value string")
         .write.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("topic", TOPIC_ALERT)
         .save())
        log.warning("Batch %d: %d ALERT terdeteksi (contoh: %s)", batch_id, len(alerts), alerts[0][1:])
    log.info("Batch %d: %d baris agregat di-upsert", batch_id, len(values))


def start_aggregation():
    clean = (
        standardize(parse_raw_json(kafka_source()))
        .filter(~F.col("is_rejected"))
        .withWatermark("event_ts", "2 minutes")
        .dropDuplicates(["msg_id", "event_ts"])        # buang pesan duplikat (QoS1 / retry)
    )
    agg = clean.groupBy(F.window("event_ts", "1 minute"), "sensor_id", "room_id").agg(
        F.avg("temperature").alias("avg_temperature"),
        F.max("temperature").alias("max_temperature"),
        F.avg("humidity").alias("avg_humidity"),
        F.avg("co2").alias("avg_co2"),
        F.max("co2").alias("max_co2"),
        F.avg("pm25").alias("avg_pm25"),
        F.avg("light").alias("avg_light"),
        F.count("*").alias("n_readings"),
        F.max("event_ts").alias("last_event_ts"),
    )
    return (
        agg.writeStream.queryName("agg_1m_to_postgres")
        .outputMode("update")
        .foreachBatch(upsert_agg)
        .option("checkpointLocation", f"{CHECKPOINT}/agg1m")
        .trigger(processingTime="10 seconds")
        .start()
    )


# ---------------------------------------------------------------------------
# Q3: Data Quality monitor + quarantine
# ---------------------------------------------------------------------------
DQ_INSERT = """
INSERT INTO ops.dq_report (run_id, layer, dataset, rule_name, total_rows, failed_rows, pass_rate, threshold, status)
VALUES %s
"""


def dq_batch(batch_df, batch_id):
    batch_df.persist()
    try:
        total = batch_df.count()
        if total == 0:
            return
        s = batch_df.agg(
            F.sum(F.col("is_rejected").cast("int")).alias("rejected"),
            F.sum((F.col("ts_format") != "iso8601").cast("int")).alias("ts_non_iso"),
            F.sum((F.size("dq_out_of_range") > 0).cast("int")).alias("out_of_range"),
            F.sum((F.size("dq_type_error") > 0).cast("int")).alias("type_error"),
            F.sum((F.size("dq_missing") > 0).cast("int")).alias("missing"),
            (F.count("msg_id") - F.countDistinct("msg_id")).alias("duplicate"),
        ).first()

        rules = {
            "record_accepted": s["rejected"],
            "timestamp_iso8601": s["ts_non_iso"],
            "metrics_in_range": s["out_of_range"],
            "metrics_type_valid": s["type_error"],
            "metrics_complete": s["missing"],
            "msg_id_unique": s["duplicate"],
        }
        run_id = f"stream-{batch_id}"
        values = []
        for rule, failed in rules.items():
            failed = int(failed or 0)
            rate = (total - failed) / total
            values.append((run_id, "stream", "sensor.raw", rule, total, failed, round(rate, 3), 0.95, dq_status(rate)))

        with pg_conn() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM ops.dq_report WHERE run_id = %s", (run_id,))   # idempotent saat replay
            execute_values(cur, DQ_INSERT, values)

        rejected = int(s["rejected"] or 0)
        C_RECORDS.labels(result="accepted").inc(total - rejected)
        C_RECORDS.labels(result="rejected").inc(rejected)
        if rejected:
            (batch_df.filter("is_rejected")
             .select("json", "reject_reason", "kafka_ts", F.lit(batch_id).alias("batch_id"))
             .write.mode("append").parquet(f"{RAW_BUCKET}/rejected/"))
        log.info("DQ batch %d: total=%d rejected=%d %s", batch_id, total, rejected, rules)
    finally:
        batch_df.unpersist()


def start_dq():
    validated = standardize(parse_raw_json(kafka_source()))
    return (
        validated.writeStream.queryName("dq_monitor")
        .foreachBatch(dq_batch)
        .option("checkpointLocation", f"{CHECKPOINT}/dq")
        .trigger(processingTime="1 minute")
        .start()
    )


# ---------------------------------------------------------------------------
# Monitoring loop
# ---------------------------------------------------------------------------
def export_progress():
    for q in spark.streams.active:
        G_ACTIVE.labels(query=q.name).set(1)
        p = q.lastProgress
        if not p:
            continue
        G_INPUT_RATE.labels(query=q.name).set(p.get("inputRowsPerSecond") or 0)
        G_PROC_RATE.labels(query=q.name).set(p.get("processedRowsPerSecond") or 0)
        G_BATCH_ROWS.labels(query=q.name).set(p.get("numInputRows") or 0)
        G_BATCH_MS.labels(query=q.name).set((p.get("durationMs") or {}).get("triggerExecution", 0))


def main():
    start_http_server(8000)
    log.info("Memulai streaming queries (Kafka=%s)...", KAFKA_BOOTSTRAP)
    queries = [start_bronze(), start_aggregation(), start_dq()]
    log.info("Query aktif: %s", [q.name for q in queries])

    while True:
        spark.streams.awaitAnyTermination(timeout=10)
        export_progress()
        for q in queries:
            if not q.isActive:
                G_ACTIVE.labels(query=q.name).set(0)
                log.error("Query %s BERHENTI: %s. Driver keluar agar di-restart.", q.name, q.exception())
                for other in queries:
                    if other.isActive:
                        other.stop()
                sys.exit(1)


if __name__ == "__main__":
    main()
