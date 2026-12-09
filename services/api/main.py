"""
SmartBuilding IoT - Data Serving REST API (FastAPI)
===================================================
Menyediakan akses terstruktur ke data hasil pemrosesan pipeline (realtime & DWH)
untuk aplikasi downstream atau integrasi sistem lain.

Keamanan:
  - Koneksi PostgreSQL menggunakan role `readonly_user` (least privilege: SELECT saja).
  - Seluruh endpoint `/api/v1/*` dilindungi autentikasi `X-API-Key` (perbandingan
    constant-time via hmac.compare_digest).
Observabilitas:
  - Mengekspos metrik Prometheus di `/metrics` (jumlah request, status, latensi).
  - Endpoint `/health` memeriksa konektivitas database.
"""
import hmac
import logging
import os
import time
from contextlib import contextmanager
from typing import Optional

import psycopg2
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [api] %(message)s")
log = logging.getLogger("api")

API_KEY = os.getenv("API_KEY", "")
if not API_KEY:
    raise RuntimeError("Environment variable API_KEY wajib diisi.")

PG_CFG = dict(
    host=os.getenv("PG_HOST", "postgres"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "iot"),
    user=os.getenv("PG_USER", "readonly_user"),
    password=os.getenv("PG_PASSWORD"),
    connect_timeout=5,
)

# Prometheus metrics
REQ_COUNT = Counter("api_requests_total", "Total HTTP request FastAPI", ["method", "path", "status"])
REQ_LATENCY = Histogram(
    "api_request_duration_seconds",
    "Durasi respon FastAPI",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

pool: Optional[ThreadedConnectionPool] = None

app = FastAPI(
    title="SmartBuilding IoT Data API",
    description=(
        "REST API untuk mengakses data lingkungan gedung (real-time & historis), "
        "alert, kualitas data, dan status pipeline."
    ),
    version="1.0.0",
)


@app.on_event("startup")
def _startup():
    global pool
    pool = ThreadedConnectionPool(minconn=1, maxconn=10, **PG_CFG)
    log.info("FastAPI terhubung ke PostgreSQL sebagai user '%s'", PG_CFG["user"])


@app.on_event("shutdown")
def _shutdown():
    if pool:
        pool.closeall()


@contextmanager
def get_cursor():
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


@app.middleware("http")
async def instrument_requests(request: Request, call_next):
    t0 = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - t0
    route = request.scope.get("route")
    path = route.path if route else request.url.path
    if path != "/metrics":
        REQ_COUNT.labels(request.method, path, str(response.status_code)).inc()
        REQ_LATENCY.labels(request.method, path).observe(elapsed)
    return response


def verify_api_key(x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")):
    if not x_api_key or not hmac.compare_digest(x_api_key, API_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header")


# ---------------------------------------------------------------------------
# Public operational endpoints
# ---------------------------------------------------------------------------
@app.get("/health", tags=["Operations"])
def health():
    try:
        with get_cursor() as cur:
            cur.execute("SELECT 1 AS ok, current_user AS db_user")
            row = cur.fetchone()
        return {"status": "healthy", "database": "connected", "db_user": row["db_user"]}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}") from exc


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ---------------------------------------------------------------------------
# Protected Data Serving endpoints (/api/v1/*)
# ---------------------------------------------------------------------------
@app.get("/api/v1/rooms/current", tags=["Realtime"], dependencies=[Depends(verify_api_key)])
def rooms_current():
    """Kondisi rata-rata terbaru per ruangan (5 menit terakhir dari stream processing)."""
    sql = """
        WITH latest AS (
            SELECT a.*,
                   ROW_NUMBER() OVER (PARTITION BY a.sensor_id ORDER BY a.window_start DESC) AS rn
            FROM realtime.sensor_agg_1m a
            WHERE a.window_start >= now() - INTERVAL '10 minutes'
        )
        SELECT l.room_id, l.room_name, l.room_type, l.floor,
               COUNT(DISTINCT lt.sensor_id)              AS active_sensors,
               ROUND(AVG(lt.avg_temperature)::numeric, 2) AS temperature_c,
               ROUND(AVG(lt.avg_humidity)::numeric, 2)    AS humidity_pct,
               ROUND(AVG(lt.avg_co2)::numeric, 1)         AS co2_ppm,
               ROUND(AVG(lt.avg_pm25)::numeric, 1)        AS pm25_ugm3,
               ROUND(AVG(lt.avg_light)::numeric, 1)       AS light_lux,
               MAX(lt.window_start)                       AS latest_window
        FROM dwh.dim_location l
        LEFT JOIN latest lt ON lt.room_id = l.room_id AND lt.rn = 1
        GROUP BY l.room_id, l.room_name, l.room_type, l.floor
        ORDER BY l.floor, l.room_id
    """
    with get_cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    return {"count": len(rows), "rooms": rows}


@app.get("/api/v1/sensors/{sensor_id}/realtime", tags=["Realtime"], dependencies=[Depends(verify_api_key)])
def sensor_realtime(sensor_id: str, minutes: int = Query(default=30, ge=1, le=1440)):
    """Deret waktu agregat per menit untuk satu sensor."""
    sql = """
        SELECT window_start, window_end, sensor_id, room_id,
               avg_temperature, max_temperature, avg_humidity,
               avg_co2, max_co2, avg_pm25, avg_light, n_readings
        FROM realtime.sensor_agg_1m
        WHERE sensor_id = %s
          AND window_start >= now() - (%s || ' minutes')::interval
        ORDER BY window_start DESC
    """
    with get_cursor() as cur:
        cur.execute(sql, (sensor_id.upper(), minutes))
        rows = cur.fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No realtime data for sensor {sensor_id}")
    return {"sensor_id": sensor_id.upper(), "minutes": minutes, "count": len(rows), "data": rows}


@app.get("/api/v1/alerts", tags=["Realtime"], dependencies=[Depends(verify_api_key)])
def list_alerts(
    severity: Optional[str] = Query(default=None, pattern="^(WARNING|CRITICAL)$"),
    room_id: Optional[str] = None,
    limit: int = Query(default=50, ge=1, le=500),
):
    """Daftar kejadian alert real-time terbaru."""
    clauses, params = [], []
    if severity:
        clauses.append("a.severity = %s")
        params.append(severity)
    if room_id:
        clauses.append("a.room_id = %s")
        params.append(room_id.upper())
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    sql = f"""
        SELECT a.alert_id, a.window_start, a.sensor_id, a.room_id, l.room_name,
               a.metric, a.value, a.threshold, a.severity, a.created_at
        FROM realtime.alerts a
        LEFT JOIN dwh.dim_location l ON a.room_id = l.room_id
        {where}
        ORDER BY a.window_start DESC, a.alert_id DESC
        LIMIT %s
    """
    params.append(limit)
    with get_cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    return {"count": len(rows), "alerts": rows}


@app.get("/api/v1/analytics/hourly", tags=["Analytics (DWH)"], dependencies=[Depends(verify_api_key)])
def analytics_hourly(
    room_id: Optional[str] = None,
    days: int = Query(default=7, ge=1, le=30),
):
    """Tren historis per jam (Gold DWH) digabung dengan cuaca luar ruangan Open-Meteo."""
    params = [days]
    room_filter = ""
    if room_id:
        room_filter = "AND l.room_id = %s"
        params.append(room_id.upper())

    sql = f"""
        SELECT t.ts_hour AS ts_wib, l.room_id, l.room_name, t.is_office_hour,
               ROUND(AVG(f.avg_temperature)::numeric, 2) AS indoor_temp_c,
               ROUND(AVG(f.avg_humidity)::numeric, 2)    AS indoor_humidity_pct,
               ROUND(AVG(f.avg_co2)::numeric, 1)         AS avg_co2_ppm,
               ROUND(AVG(f.avg_pm25)::numeric, 1)        AS avg_pm25_ugm3,
               SUM(f.n_readings)                         AS total_readings,
               w.outdoor_temp                            AS outdoor_temp_c,
               w.outdoor_humidity                        AS outdoor_humidity_pct,
               w.precipitation_mm
        FROM dwh.fact_sensor_hourly f
        JOIN dwh.dim_time t     ON f.time_key = t.time_key
        JOIN dwh.dim_location l ON f.location_key = l.location_key
        LEFT JOIN dwh.fact_weather_hourly w ON f.time_key = w.time_key
        WHERE t.ts_hour >= (now() AT TIME ZONE 'Asia/Jakarta') - (%s || ' days')::interval
        {room_filter}
        GROUP BY t.ts_hour, l.room_id, l.room_name, t.is_office_hour,
                 w.outdoor_temp, w.outdoor_humidity, w.precipitation_mm
        ORDER BY t.ts_hour DESC, l.room_id
        LIMIT 1000
    """
    with get_cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    return {"days": days, "room_id": room_id, "count": len(rows), "data": rows}


@app.get("/api/v1/analytics/room-summary", tags=["Analytics (DWH)"], dependencies=[Depends(verify_api_key)])
def room_summary(days: int = Query(default=7, ge=1, le=30)):
    """Perbandingan statistik kualitas lingkungan antar ruangan (jam kantor vs luar jam kantor)."""
    sql = """
        SELECT l.room_id, l.room_name, l.room_type, t.is_office_hour,
               ROUND(AVG(f.avg_temperature)::numeric, 2) AS avg_temp_c,
               ROUND(MAX(f.max_temperature)::numeric, 2) AS max_temp_c,
               ROUND(AVG(f.avg_co2)::numeric, 1)         AS avg_co2_ppm,
               ROUND(MAX(f.max_co2)::numeric, 1)         AS max_co2_ppm,
               ROUND(AVG(f.avg_pm25)::numeric, 1)        AS avg_pm25_ugm3,
               SUM(f.n_readings)                         AS total_readings
        FROM dwh.fact_sensor_hourly f
        JOIN dwh.dim_time t     ON f.time_key = t.time_key
        JOIN dwh.dim_location l ON f.location_key = l.location_key
        WHERE t.ts_hour >= (now() AT TIME ZONE 'Asia/Jakarta') - (%s || ' days')::interval
        GROUP BY l.room_id, l.room_name, l.room_type, t.is_office_hour
        ORDER BY l.room_id, t.is_office_hour DESC
    """
    with get_cursor() as cur:
        cur.execute(sql, (days,))
        rows = cur.fetchall()
    return {"days": days, "summary": rows}


@app.get("/api/v1/ops/dq-summary", tags=["Operations"], dependencies=[Depends(verify_api_key)])
def dq_summary():
    """Hasil pemeriksaan kualitas data terbaru per layer & dataset."""
    sql = """
        WITH ranked AS (
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY layer, dataset, rule_name ORDER BY id DESC) AS rn
            FROM ops.dq_report
        )
        SELECT run_id, run_ts, layer, dataset, rule_name,
               total_rows, failed_rows, pass_rate, status
        FROM ranked
        WHERE rn = 1
        ORDER BY layer, dataset, rule_name
    """
    with get_cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    return {"count": len(rows), "rules": rows}


@app.get("/api/v1/ops/pipeline-runs", tags=["Operations"], dependencies=[Depends(verify_api_key)])
def pipeline_runs(limit: int = Query(default=20, ge=1, le=100)):
    """Riwayat eksekusi & audit pipeline batch."""
    sql = """
        SELECT id, run_id, pipeline, task, status, rows_in, rows_out,
               started_at, finished_at, message
        FROM ops.pipeline_runs
        ORDER BY id DESC
        LIMIT %s
    """
    with get_cursor() as cur:
        cur.execute(sql, (limit,))
        rows = cur.fetchall()
    return {"count": len(rows), "runs": rows}
