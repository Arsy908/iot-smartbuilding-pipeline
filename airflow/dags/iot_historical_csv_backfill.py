"""
DAG 2: iot_historical_csv_backfill
==================================
DAG manual untuk mendemonstrasikan batch ingestion dari dataset CSV historis
selama 7 hari terakhir (~20.000 baris, sudah mengandung ~6% data kotor) agar
dashboard analitik langsung memiliki tren historis 7 hari + perbandingan cuaca luar.

  generate_historical_csv ──► spark_backfill_historical
  backfill_weather_7d     ──┘ (berjalan paralel)
"""
import csv
import io
import logging
import math
import random
import uuid
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from callbacks import notify_failure
from etl_helpers import ingest_open_meteo_weather, s3_client, validate_warehouse_dq

log = logging.getLogger("airflow.dag.backfill")

WIB = timezone(timedelta(hours=7))
ROOMS = {
    "R101": (1, 40, 26.0, "classroom"),
    "R102": (1, 30, 24.5, "laboratory"),
    "R201": (2, 15, 25.5, "office"),
    "R202": (2, 20, 25.0, "meeting"),
    "R301": (3, 0, 19.0, "server_room"),
}
ROOM_IDS = list(ROOMS.keys())
SENSORS = [
    {"sensor_id": f"S{i + 1:02d}", "room_id": ROOM_IDS[i // 4], "floor": ROOMS[ROOM_IDS[i // 4]][0]}
    for i in range(20)
]


def generate_historical_csv(**context):
    """Bangkitkan dataset CSV historis 7 hari (interval 10 menit, + data kotor) ke s3://iot-raw/historical/."""
    rng = random.Random(42)
    now_utc = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    # Berhenti 2 jam sebelum jam sekarang agar tidak tumpang tindih dengan data live stream hari ini
    end_utc = now_utc - timedelta(hours=2)
    start_utc = end_utc - timedelta(days=7)

    buf = io.StringIO()
    fields = [
        "msg_id", "sensor_id", "room_id", "floor", "ts", "seq",
        "temperature", "humidity", "co2", "pm25", "light", "battery", "_ingest_ts",
    ]
    writer = csv.DictWriter(buf, fieldnames=fields)
    writer.writeheader()

    seq = 0
    total_rows = 0
    dirty_counts = {"missing": 0, "duplicate": 0, "out_of_range": 0, "bad_ts": 0, "schema": 0}
    ts_cur = start_utc
    while ts_cur < end_utc:
        ts_wib = ts_cur.astimezone(WIB)
        h = ts_wib.hour + ts_wib.minute / 60
        is_weekday = ts_wib.weekday() < 5
        office = is_weekday and 7 <= h < 17

        for s in SENSORS:
            room_id = s["room_id"]
            floor, cap, base_temp, rtype = ROOMS[room_id]
            occ = 0.0 if rtype == "server_room" else (
                (0.35 + 0.55 * math.sin(math.pi * (h - 7) / 10)) if office else 0.03
            )
            temp = base_temp + 1.5 * math.sin(2 * math.pi * (h - 9) / 24) + occ * 2.5 + rng.gauss(0, 0.4)
            hum = min(max(65 - (temp - 26) * 2 + rng.gauss(0, 2), 10), 98)
            co2 = max(380, 420 + occ * cap * 20 + rng.gauss(0, 18))
            pm25 = max(1.0, 18 + 6 * math.sin(2 * math.pi * (h - 7) / 24) + rng.gauss(0, 3))
            light = (200 if rtype == "server_room" else (450 if office else 25)) + rng.gauss(0, 18)
            bat = max(20.0, 98.0 - (ts_cur - start_utc).total_seconds() / 86400 * 1.5)

            seq += 1
            iso = ts_cur.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            row = {
                "msg_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"hist-{seq}")),
                "sensor_id": s["sensor_id"],
                "room_id": room_id,
                "floor": floor,
                "ts": iso,
                "seq": seq,
                "temperature": round(temp, 2),
                "humidity": round(hum, 2),
                "co2": round(co2, 1),
                "pm25": round(pm25, 1),
                "light": round(max(0.0, light), 1),
                "battery": round(bat, 2),
                "_ingest_ts": iso,
            }

            # Sisipkan data kotor secara terkontrol untuk pengujian DQ batch
            r = rng.random()
            if r < 0.005:
                row["sensor_id"] = ""
                dirty_counts["schema"] += 1
            elif r < 0.010:
                row["temperature"] = "invalid_num"
                dirty_counts["schema"] += 1
            elif r < 0.020:
                row["ts"] = ts_wib.strftime("%d/%m/%Y %H:%M:%S")
                dirty_counts["bad_ts"] += 1
            elif r < 0.030:
                row["temperature"] = 999.0
                dirty_counts["out_of_range"] += 1
            elif r < 0.060:
                row[rng.choice(["temperature", "humidity", "co2", "pm25"])] = ""
                dirty_counts["missing"] += 1

            writer.writerow(row)
            total_rows += 1

            if rng.random() < 0.02:
                writer.writerow(row)
                total_rows += 1
                dirty_counts["duplicate"] += 1

        ts_cur += timedelta(minutes=10)

    key = "historical/historical_7d.csv"
    s3_client().put_object(
        Bucket="iot-raw",
        Key=key,
        Body=buf.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
    log.info("Dataset CSV historis (%d baris, dirty=%s) diunggah ke s3://iot-raw/%s", total_rows, dirty_counts, key)


default_args = {
    "owner": "tim-pid",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="iot_historical_csv_backfill",
    description="Backfill manual 7 hari dari dataset CSV historis + Open-Meteo 7 hari ke DWH",
    default_args=default_args,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["iot", "backfill", "csv", "dwh"],
) as dag:
    t_gen_csv = PythonOperator(
        task_id="generate_historical_csv",
        python_callable=generate_historical_csv,
    )

    t_spark_hist = BashOperator(
        task_id="spark_backfill_historical",
        bash_command=(
            "spark-submit "
            "--master spark://spark-master:7077 "
            "--conf spark.driver.host=airflow-scheduler "
            "--conf spark.driver.extraClassPath=/opt/spark-jars/* "
            "--total-executor-cores 2 "
            "--executor-memory 768m "
            "--driver-memory 512m "
            "--py-files /opt/spark-apps/common.py "
            "/opt/spark-apps/batch_etl.py "
            "--mode historical --run-id '{{ run_id }}'"
        ),
    )

    t_weather_7d = PythonOperator(
        task_id="backfill_weather_7d",
        python_callable=ingest_open_meteo_weather,
        op_kwargs={"past_days": 7},
    )

    t_dq_gate = PythonOperator(
        task_id="validate_warehouse_dq",
        python_callable=validate_warehouse_dq,
    )

    t_gen_csv >> t_spark_hist >> t_dq_gate
    t_weather_7d >> t_dq_gate
