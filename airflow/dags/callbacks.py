"""
Callback notifikasi kegagalan & audit untuk seluruh DAG Airflow.
- Mencatat status kegagalan ke tabel PostgreSQL `ops.pipeline_runs`.
- Mengirim notifikasi ke Discord Webhook (jika `DISCORD_WEBHOOK_URL` diisi di .env).
"""
import logging
import os
from datetime import datetime, timezone

import psycopg2
import requests

log = logging.getLogger("airflow.callbacks")


def _pg_connect():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "iot"),
        user=os.getenv("PG_USER", "etl_writer"),
        password=os.getenv("PG_PASSWORD"),
        connect_timeout=10,
    )


def notify_failure(context):
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exc = context.get("exception")
    err_text = str(exc)[:400] if exc else "Task failed without exception message"
    log_url = getattr(ti, "log_url", "")

    log.error(
        "[ALERT-FAILURE] DAG=%s task=%s run_id=%s error=%s",
        dag_id, task_id, run_id, err_text,
    )

    # 1. Catat ke ops.pipeline_runs agar tampil di dashboard & audit
    try:
        conn = _pg_connect()
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.pipeline_runs
                  (run_id, pipeline, task, status, started_at, finished_at, message)
                VALUES (%s, %s, %s, 'FAILED', %s, now(), %s)
                """,
                (run_id, dag_id, task_id, datetime.now(timezone.utc), err_text),
            )
        conn.close()
    except Exception as db_exc:  # noqa: BLE001
        log.warning("Gagal mencatat failure ke ops.pipeline_runs: %s", db_exc)

    # 2. Kirim notifikasi ke Discord Webhook (opsional, dari .env)
    webhook = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not webhook:
        log.info("DISCORD_WEBHOOK_URL kosong -> notifikasi hanya dicatat di log & ops.pipeline_runs.")
        return

    payload = {
        "username": "SmartBuilding IoT Pipeline",
        "embeds": [
            {
                "title": f"Pipeline GAGAL: {dag_id}",
                "color": 15158332,  # merah
                "fields": [
                    {"name": "Task", "value": f"`{task_id}`", "inline": True},
                    {"name": "Run ID", "value": f"`{run_id}`", "inline": True},
                    {"name": "Error", "value": f"```{err_text}```", "inline": False},
                ],
                "footer": {"text": log_url or "Apache Airflow"},
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        ],
    }
    try:
        resp = requests.post(webhook, json=payload, timeout=10)
        resp.raise_for_status()
        log.info("Notifikasi kegagalan berhasil dikirim ke Discord.")
    except Exception as wh_exc:  # noqa: BLE001
        log.warning("Gagal mengirim webhook Discord: %s", wh_exc)
