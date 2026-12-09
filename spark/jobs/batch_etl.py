"""
Spark Batch ETL + Data Quality - SmartBuilding IoT
==================================================
Pemrosesan batch untuk data historis/periodik:
  1. Extract  : membaca data mentah dari data lake (Bronze)
                - mode=raw        : s3a://iot-raw/sensor/ (hasil arsip stream)
                - mode=historical : s3a://iot-raw/historical/ (dataset CSV historis)
  2. Transform: cleaning & validasi menggunakan aturan bersama (common.standardize)
                + deduplikasi global berdasarkan msg_id
  3. Quality  : menghitung metrik kualitas data BEFORE vs AFTER -> ops.dq_report
                + menyimpan record ditolak ke s3a://iot-raw/rejected_batch/
  4. Load     :
                - Silver (clean data lake) : s3a://iot-clean/sensor/ (Parquet, partisi dt & source)
                - Gold (data warehouse)    : UPSERT ke dwh.fact_sensor_hourly (star schema, WIB)
                - Audit log                : ops.pipeline_runs
"""
import argparse
import logging
import sys
from datetime import datetime, timezone

from psycopg2.extras import execute_values
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import (CLEAN_BUCKET, RAW_BUCKET, build_spark, dq_status,
                    parse_raw_json, pg_conn, standardize)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [batch] %(message)s")
log = logging.getLogger("batch")

FACT_UPSERT = """
INSERT INTO dwh.fact_sensor_hourly
  (time_key, sensor_key, location_key,
   avg_temperature, min_temperature, max_temperature,
   avg_humidity, avg_co2, max_co2, avg_pm25, max_pm25,
   avg_light, min_battery, n_readings, n_rejected)
VALUES %s
ON CONFLICT (time_key, sensor_key) DO UPDATE SET
  location_key    = EXCLUDED.location_key,
  avg_temperature = EXCLUDED.avg_temperature,
  min_temperature = EXCLUDED.min_temperature,
  max_temperature = EXCLUDED.max_temperature,
  avg_humidity    = EXCLUDED.avg_humidity,
  avg_co2         = EXCLUDED.avg_co2,
  max_co2         = EXCLUDED.max_co2,
  avg_pm25        = EXCLUDED.avg_pm25,
  max_pm25        = EXCLUDED.max_pm25,
  avg_light       = EXCLUDED.avg_light,
  min_battery     = EXCLUDED.min_battery,
  n_readings      = EXCLUDED.n_readings,
  n_rejected      = EXCLUDED.n_rejected,
  loaded_at       = now()
"""

DQ_INSERT = """
INSERT INTO ops.dq_report
  (run_id, layer, dataset, rule_name, total_rows, failed_rows, pass_rate, threshold, status)
VALUES %s
"""

RUN_INSERT = """
INSERT INTO ops.pipeline_runs
  (run_id, pipeline, task, status, rows_in, rows_out, started_at, finished_at, message)
VALUES (%s, %s, %s, %s, %s, %s, %s, now(), %s)
"""


def r2(v):
    return None if v is None else round(float(v), 2)


def r1(v):
    return None if v is None else round(float(v), 1)


def load_dimensions():
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT sensor_id, sensor_key, location_key FROM dwh.dim_sensor")
        sensors = {sid: (sk, lk) for sid, sk, lk in cur.fetchall()}
        cur.execute("SELECT time_key FROM dwh.dim_time")
        valid_time_keys = {row[0] for row in cur.fetchall()}
    return sensors, valid_time_keys


def run_batch(mode: str, run_id: str):
    started_at = datetime.now(timezone.utc)
    dataset = "bronze_sensor_raw" if mode == "raw" else "historical_csv"
    source_tag = "stream" if mode == "raw" else "historical"

    spark = build_spark(f"iot-batch-etl-{mode}")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    try:
        # 1. EXTRACT (Bronze)
        if mode == "raw":
            raw_path = f"{RAW_BUCKET}/sensor/"
            log.info("Membaca Bronze Parquet dari %s ...", raw_path)
            raw_df = parse_raw_json(spark.read.parquet(raw_path), "json")
        else:
            raw_path = f"{RAW_BUCKET}/historical/"
            log.info("Membaca Historical CSV dari %s ...", raw_path)
            raw_df = (
                spark.read.option("header", "true")
                .option("inferSchema", "false")
                .csv(raw_path)
            )
            for opt_col in ("_mqtt_topic", "_ingest_ts"):
                if opt_col not in raw_df.columns:
                    raw_df = raw_df.withColumn(opt_col, F.lit(None).cast("string"))

        # 2. TRANSFORM & VALIDATE (aturan bersama dengan stream)
        validated = standardize(raw_df).persist()
        total_raw = validated.count()
        if total_raw == 0:
            log.warning("Tidak ada data ditemukan pada %s. Batch dilewati.", raw_path)
            return

        # 3. DATA QUALITY SUMMARY (BEFORE CLEANING)
        s = validated.agg(
            F.sum(F.col("is_rejected").cast("int")).alias("rejected"),
            F.sum((F.col("ts_format") != "iso8601").cast("int")).alias("ts_non_iso"),
            F.sum((F.size("dq_out_of_range") > 0).cast("int")).alias("out_of_range"),
            F.sum((F.size("dq_type_error") > 0).cast("int")).alias("type_error"),
            F.sum((F.size("dq_missing") > 0).cast("int")).alias("missing"),
            (F.count("msg_id") - F.countDistinct("msg_id")).alias("duplicate"),
        ).first()

        rules = {
            "record_accepted": int(s["rejected"] or 0),
            "timestamp_iso8601": int(s["ts_non_iso"] or 0),
            "metrics_in_range": int(s["out_of_range"] or 0),
            "metrics_type_valid": int(s["type_error"] or 0),
            "metrics_complete": int(s["missing"] or 0),
            "msg_id_unique": int(s["duplicate"] or 0),
        }

        # Simpan record yang ditolak ke quarantine batch
        rejected_count = rules["record_accepted"]
        if rejected_count > 0:
            (
                validated.filter("is_rejected")
                .select("msg_id", "sensor_id", "room_id", "ts", "reject_reason", F.lit(run_id).alias("run_id"))
                .write.mode("append")
                .parquet(f"{RAW_BUCKET}/rejected_batch/")
            )

        # Deduplikasi global (ambil kemunculan pertama per msg_id)
        dedup_key = F.coalesce(F.col("msg_id"), F.concat_ws("|", "sensor_id", "ts", "seq"))
        win = Window.partitionBy(dedup_key).orderBy(F.col("ingest_ts").asc_nulls_last())
        clean_df = (
            validated.filter(~F.col("is_rejected"))
            .withColumn("_rn", F.row_number().over(win))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .withColumn("ts_wib", F.from_utc_timestamp("event_ts", "Asia/Jakarta"))
            .withColumn("dt", F.date_format("ts_wib", "yyyy-MM-dd"))
            .withColumn("source", F.lit(source_tag))
            .persist()
        )
        total_clean = clean_df.count()
        dups_removed = (total_raw - rejected_count) - total_clean

        # 4. LOAD SILVER (Clean Data Lake - Parquet terpartisi)
        silver_cols = [
            "msg_id", "sensor_id", "room_id", "floor", "event_ts", "seq",
            "temperature", "humidity", "co2", "pm25", "light", "battery",
            "ingest_ts", "dt", "source",
        ]
        (
            clean_df.select(*silver_cols)
            .write.mode("overwrite")
            .partitionBy("dt", "source")
            .parquet(f"{CLEAN_BUCKET}/sensor/")
        )
        log.info("Silver Parquet ditulis ke %s/sensor/ (%d baris bersih)", CLEAN_BUCKET, total_clean)

        # 5. LOAD GOLD (Data Warehouse - Star Schema per jam WIB)
        hourly = (
            clean_df.withColumn("time_key", F.date_format("ts_wib", "yyyyMMddHH").cast("int"))
            .groupBy("time_key", "sensor_id")
            .agg(
                F.avg("temperature").alias("avg_temp"),
                F.min("temperature").alias("min_temp"),
                F.max("temperature").alias("max_temp"),
                F.avg("humidity").alias("avg_hum"),
                F.avg("co2").alias("avg_co2"),
                F.max("co2").alias("max_co2"),
                F.avg("pm25").alias("avg_pm25"),
                F.max("pm25").alias("max_pm25"),
                F.avg("light").alias("avg_light"),
                F.min("battery").alias("min_bat"),
                F.count("*").alias("n_readings"),
            )
            .collect()
        )

        # Hitung rejected per (time_key, sensor_id) bila timestamp & sensor_id tersedia
        rej_map = {}
        if rejected_count > 0:
            rej_rows = (
                validated.filter("is_rejected AND event_ts IS NOT NULL AND sensor_id IS NOT NULL")
                .withColumn("time_key", F.date_format(F.from_utc_timestamp("event_ts", "Asia/Jakarta"), "yyyyMMddHH").cast("int"))
                .groupBy("time_key", "sensor_id")
                .count()
                .collect()
            )
            rej_map = {(r["time_key"], r["sensor_id"]): int(r["count"]) for r in rej_rows}

        sensors, valid_time_keys = load_dimensions()
        fact_values = []
        for r in hourly:
            tk, sid = int(r["time_key"]), r["sensor_id"]
            if sid not in sensors or tk not in valid_time_keys:
                continue
            sk, lk = sensors[sid]
            fact_values.append((
                tk, sk, lk,
                r2(r["avg_temp"]), r2(r["min_temp"]), r2(r["max_temp"]),
                r2(r["avg_hum"]),
                r1(r["avg_co2"]), r1(r["max_co2"]),
                r1(r["avg_pm25"]), r1(r["max_pm25"]),
                r1(r["avg_light"]), r2(r["min_bat"]),
                int(r["n_readings"]), rej_map.get((tk, sid), 0),
            ))

        dq_values = []
        for rule, failed in rules.items():
            rate = (total_raw - failed) / total_raw
            dq_values.append((
                run_id, "batch", dataset, rule, total_raw, failed, round(rate, 3), 0.95, dq_status(rate),
            ))

        summary_msg = (
            f"mode={mode} | BEFORE={total_raw} -> AFTER={total_clean} | "
            f"rejected={rejected_count}, dups_removed={dups_removed}, "
            f"out_of_range_nulled={rules['metrics_in_range']}, "
            f"type_err_nulled={rules['metrics_type_valid']}, "
            f"ts_normalized={rules['timestamp_iso8601']}, "
            f"gold_hourly_rows={len(fact_values)}"
        )

        with pg_conn() as conn, conn.cursor() as cur:
            if fact_values:
                execute_values(cur, FACT_UPSERT, fact_values)
            cur.execute("DELETE FROM ops.dq_report WHERE run_id = %s AND layer = 'batch'", (run_id,))
            execute_values(cur, DQ_INSERT, dq_values)
            cur.execute(
                RUN_INSERT,
                (run_id, f"batch_etl_{mode}", "spark_batch_sensor_etl", "SUCCESS",
                 total_raw, total_clean, started_at, summary_msg),
            )

        log.info("=== RINGKASAN BATCH ETL (BEFORE vs AFTER) ===")
        log.info(summary_msg)
        validated.unpersist()
        clean_df.unpersist()

    except Exception as exc:
        log.exception("Batch ETL GAGAL: %s", exc)
        try:
            with pg_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    RUN_INSERT,
                    (run_id, f"batch_etl_{mode}", "spark_batch_sensor_etl", "FAILED",
                     0, 0, started_at, str(exc)[:500]),
                )
        except Exception:
            pass
        sys.exit(1)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="SmartBuilding IoT Spark Batch ETL")
    parser.add_argument("--mode", choices=["raw", "historical"], default="raw")
    parser.add_argument("--run-id", default=f"batch-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}")
    args = parser.parse_args()
    run_batch(args.mode, args.run_id)


if __name__ == "__main__":
    main()
