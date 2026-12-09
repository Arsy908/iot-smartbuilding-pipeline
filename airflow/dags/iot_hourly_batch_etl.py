"""
DAG 1: iot_hourly_batch_etl
===========================
Orkestrasi batch pipeline periodik (@hourly, bisa di-trigger manual kapan saja):

  ingest_open_meteo_weather ──┐
                              ├──► validate_warehouse_dq
  check_raw_lake_data ──► spark_batch_sensor_etl ──┘

Fitur orkestrasi yang didemonstrasikan:
  - Scheduling periodik (@hourly) + dependensi paralel & sekuensial
  - Retry otomatis (retries=2, delay=30 detik)
  - Failure notification callback -> ops.pipeline_runs & Discord Webhook
  - Integrasi sumber eksternal REST API (Open-Meteo, cuaca Malang)
  - Eksekusi PySpark terdistribusi pada cluster spark://spark-master:7077
"""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from callbacks import notify_failure
from etl_helpers import (
    check_raw_lake_data,
    ingest_open_meteo_weather,
    validate_warehouse_dq,
)

default_args = {
    "owner": "tim-pid",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="iot_hourly_batch_etl",
    description="Batch ETL periodik: Open-Meteo API + Spark Bronze->Silver->Gold + DQ Gate",
    default_args=default_args,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="@hourly",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["iot", "batch", "spark", "dwh"],
) as dag:
    t_weather = PythonOperator(
        task_id="ingest_open_meteo_weather",
        python_callable=ingest_open_meteo_weather,
        op_kwargs={"past_days": 2},
    )

    t_check_raw = PythonOperator(
        task_id="check_raw_lake_data",
        python_callable=check_raw_lake_data,
    )

    t_spark_batch = BashOperator(
        task_id="spark_batch_sensor_etl",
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
            "--mode raw --run-id '{{ run_id }}'"
        ),
    )

    t_dq_gate = PythonOperator(
        task_id="validate_warehouse_dq",
        python_callable=validate_warehouse_dq,
    )

    t_check_raw >> t_spark_batch >> t_dq_gate
    t_weather >> t_dq_gate
