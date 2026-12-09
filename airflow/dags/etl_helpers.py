"""
Fungsi helper bersama untuk DAG Airflow (Weather API, S3 check, Warehouse DQ Gate).
Dipisah dari file DAG agar tidak terjadi duplikasi parsing DAG oleh Airflow DagBag.
"""
import json
import logging
import os
from datetime import datetime, timezone

import boto3
import psycopg2
import requests
from botocore.config import Config
from psycopg2.extras import execute_values

log = logging.getLogger("airflow.etl_helpers")

# Koordinat Malang (Gedung Teknik Komputer / Universitas Brawijaya)
LAT = float(os.getenv("WEATHER_LAT", "-7.9525"))
LON = float(os.getenv("WEATHER_LON", "112.6137"))


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def pg_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "iot"),
        user=os.getenv("PG_USER", "etl_writer"),
        password=os.getenv("PG_PASSWORD"),
        connect_timeout=10,
    )


def ingest_open_meteo_weather(past_days: int = 2, **context):
    """Ambil data cuaca luar ruangan per jam dari Open-Meteo REST API -> Bronze S3 + Gold DWH."""
    started = datetime.now(timezone.utc)
    run_id = context["run_id"]
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": LAT,
        "longitude": LON,
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
        "past_days": past_days,
        "forecast_days": 1,
        "timezone": "Asia/Jakarta",
    }

    log.info("Mengambil data cuaca dari Open-Meteo (lat=%s, lon=%s, past_days=%d)...", LAT, LON, past_days)
    resp = requests.get(url, params=params, timeout=20)
    resp.raise_for_status()
    data = resp.json()

    # 1. Simpan raw JSON ke Bronze layer data lake
    now_utc = datetime.now(timezone.utc)
    key = f"weather/dt={now_utc.strftime('%Y-%m-%d')}/weather_{now_utc.strftime('%Y%m%d_%H%M%S')}.json"
    s3_client().put_object(
        Bucket="iot-raw",
        Key=key,
        Body=json.dumps(data).encode("utf-8"),
        ContentType="application/json",
    )
    log.info("Raw weather JSON tersimpan di s3://iot-raw/%s", key)

    # 2. Validasi & transformasi ke star schema dwh.fact_weather_hourly
    hourly = data.get("hourly") or {}
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    hums = hourly.get("relative_humidity_2m", [])
    precs = hourly.get("precipitation", [])
    winds = hourly.get("wind_speed_10m", [])

    conn = pg_conn()
    with conn, conn.cursor() as cur:
        cur.execute("SELECT time_key FROM dwh.dim_time")
        valid_keys = {r[0] for r in cur.fetchall()}

        rows = []
        for t, temp, hum, prec, wind in zip(times, temps, hums, precs, winds):
            dt = datetime.strptime(t, "%Y-%m-%dT%H:%M")
            tk = int(dt.strftime("%Y%m%d%H"))
            if tk not in valid_keys:
                continue
            if temp is not None and not (-10 <= temp <= 55):
                temp = None
            if hum is not None and not (0 <= hum <= 100):
                hum = None
            rows.append((tk, temp, hum, prec, wind, "open-meteo"))

        if rows:
            execute_values(
                cur,
                """
                INSERT INTO dwh.fact_weather_hourly
                  (time_key, outdoor_temp, outdoor_humidity, precipitation_mm, wind_speed_kmh, source)
                VALUES %s
                ON CONFLICT (time_key) DO UPDATE SET
                  outdoor_temp     = EXCLUDED.outdoor_temp,
                  outdoor_humidity = EXCLUDED.outdoor_humidity,
                  precipitation_mm = EXCLUDED.precipitation_mm,
                  wind_speed_kmh   = EXCLUDED.wind_speed_kmh,
                  loaded_at        = now()
                """,
                rows,
            )
        cur.execute(
            """
            INSERT INTO ops.pipeline_runs
              (run_id, pipeline, task, status, rows_in, rows_out, started_at, finished_at, message)
            VALUES (%s, %s, %s, 'SUCCESS', %s, %s, %s, now(), %s)
            """,
            (run_id, context["dag"].dag_id, context["task"].task_id, len(times), len(rows),
             started, f"raw={key}, upserted={len(rows)}"),
        )
    conn.close()
    log.info("Weather ETL selesai: %d baris di-upsert ke dwh.fact_weather_hourly", len(rows))


def check_raw_lake_data(**context):
    """Pastikan file Parquet mentah tersedia di s3://iot-raw/sensor/ sebelum Spark batch jalan."""
    resp = s3_client().list_objects_v2(Bucket="iot-raw", Prefix="sensor/")
    parquet_files = [
        o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".parquet")
    ]
    if not parquet_files:
        raise RuntimeError(
            "Belum ada file Parquet di s3://iot-raw/sensor/. "
            "Pastikan spark-stream sudah berjalan minimal 1 menit."
        )
    log.info("Ditemukan %d file Parquet mentah di iot-raw/sensor/.", len(parquet_files))


def validate_warehouse_dq(**context):
    """Quality gate di Gold Warehouse: memastikan tidak ada nilai di luar rentang di tabel fact."""
    started = datetime.now(timezone.utc)
    run_id = context["run_id"]
    conn = pg_conn()
    with conn, conn.cursor() as cur:
        cur.execute("""
            SELECT count(*) AS total_rows,
                   count(*) FILTER (WHERE avg_temperature < -20 OR avg_temperature > 60) AS bad_temp,
                   count(*) FILTER (WHERE avg_humidity < 0 OR avg_humidity > 100)       AS bad_hum,
                   count(*) FILTER (WHERE avg_co2 < 300 OR avg_co2 > 10000)             AS bad_co2
            FROM dwh.fact_sensor_hourly
        """)
        total_sensor, bad_temp, bad_hum, bad_co2 = cur.fetchone()

        cur.execute("SELECT count(*) FROM dwh.fact_weather_hourly")
        total_weather = cur.fetchone()[0]

        issues = bad_temp + bad_hum + bad_co2
        if total_sensor == 0:
            raise AssertionError("DQ Gate GAGAL: dwh.fact_sensor_hourly masih kosong.")
        if issues > 0:
            raise AssertionError(
                f"DQ Gate GAGAL: ditemukan {issues} baris anomali di warehouse "
                f"(bad_temp={bad_temp}, bad_hum={bad_hum}, bad_co2={bad_co2})."
            )

        msg = (
            f"Warehouse DQ PASS: fact_sensor_hourly={total_sensor} rows, "
            f"fact_weather_hourly={total_weather} rows, anomalies=0"
        )
        cur.execute(
            """
            INSERT INTO ops.pipeline_runs
              (run_id, pipeline, task, status, rows_in, rows_out, started_at, finished_at, message)
            VALUES (%s, %s, %s, 'SUCCESS', %s, %s, %s, now(), %s)
            """,
            (run_id, context["dag"].dag_id, context["task"].task_id,
             total_sensor, total_sensor, started, msg),
        )
    conn.close()
    log.info(msg)
