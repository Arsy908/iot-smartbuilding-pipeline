"""
Modul bersama untuk job Spark (streaming & batch).

Aturan validasi & cleaning didefinisikan SATU KALI di sini sehingga
stream processing dan batch processing menerapkan aturan yang identik.
"""
import os
from contextlib import contextmanager

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ---------------------------------------------------------------------------
# Konfigurasi
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")

RAW_BUCKET = "s3a://iot-raw"
CLEAN_BUCKET = "s3a://iot-clean"

PG = {
    "host": os.getenv("PG_HOST", "postgres"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "iot"),
    "user": os.getenv("PG_USER", "etl_writer"),
    "password": os.getenv("PG_PASSWORD"),
}

# ---------------------------------------------------------------------------
# Aturan Data Quality (didokumentasikan di docs/data-quality-rules.md)
# ---------------------------------------------------------------------------
# Field JSON dibaca sebagai STRING terlebih dahulu agar kesalahan tipe data
# dapat dideteksi (bukan langsung hilang menjadi null).
RAW_FIELDS = ["msg_id", "sensor_id", "room_id", "floor", "ts", "seq",
              "temperature", "humidity", "co2", "pm25", "light", "battery",
              "_mqtt_topic", "_ingest_ts"]
RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in RAW_FIELDS])

# Rentang nilai fisik yang masuk akal untuk sensor dalam ruangan
VALID_RANGES = {
    "temperature": (-20.0, 60.0),    # derajat Celsius
    "humidity": (0.0, 100.0),        # % RH
    "co2": (300.0, 10000.0),         # ppm
    "pm25": (0.0, 1000.0),           # ug/m3
    "light": (0.0, 100000.0),        # lux
    "battery": (0.0, 100.0),         # %
}
METRICS = ["temperature", "humidity", "co2", "pm25", "light"]
VALID_ROOMS = ["R101", "R102", "R201", "R202", "R301"]


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def parse_raw_json(df: DataFrame, json_col: str = "json") -> DataFrame:
    """Parse kolom JSON mentah menjadi kolom-kolom string."""
    return df.withColumn("_j", F.from_json(F.col(json_col), RAW_SCHEMA)).select("*", "_j.*").drop("_j")


def standardize(df: DataFrame) -> DataFrame:
    """
    Cleaning + validasi satu record sensor.

    Output menambahkan kolom:
      event_ts        : timestamp UTC hasil standarisasi berbagai format
      ts_format       : iso8601 | epoch | dmy_wib | invalid | missing
      dq_type_error   : array metrik dengan tipe data salah (-> di-null-kan)
      dq_out_of_range : array metrik di luar rentang fisik (-> di-null-kan)
      dq_missing      : array metrik yang memang kosong dari sensor
      reject_reason   : alasan record ditolak (null = diterima)
      is_rejected     : boolean
    """
    ts = F.trim(F.col("ts"))
    epoch_re = r"^\d{10}$"
    dmy_re = r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$"

    df = (
        df.withColumn(
            "event_ts",
            F.when(ts.rlike(epoch_re), F.timestamp_seconds(ts.cast("long")))
            .when(ts.rlike(dmy_re),
                  F.to_utc_timestamp(F.to_timestamp(ts, "dd/MM/yyyy HH:mm:ss"), "Asia/Jakarta"))
            .otherwise(F.to_timestamp(ts)),
        )
        .withColumn(
            "ts_format",
            F.when(ts.isNull(), "missing")
            .when(ts.rlike(epoch_re), "epoch")
            .when(ts.rlike(dmy_re), "dmy_wib")
            .when(F.col("event_ts").isNotNull(), "iso8601")
            .otherwise("invalid"),
        )
    )

    # Evaluasi flag DQ dari kolom string MENTAH terlebih dahulu sebelum kolom
    # ditimpa oleh hasil cleaning numerik (mencegah out_of_range / type_error
    # terhitung sebagai missing).
    type_err, oor, missing = [], [], []
    cleaned_cols = {}
    for m, (lo, hi) in VALID_RANGES.items():
        raw = F.col(m)
        num = raw.cast("double")
        type_err.append(F.when(raw.isNotNull() & num.isNull(), F.lit(m)))
        oor.append(F.when(num.isNotNull() & ((num < lo) | (num > hi)), F.lit(m)))
        missing.append(F.when(raw.isNull(), F.lit(m)))
        cleaned_cols[m] = F.when(num.between(lo, hi), num).otherwise(F.lit(None).cast("double"))

    not_null = lambda arr: F.filter(F.array(*arr), lambda x: x.isNotNull())  # noqa: E731
    df = (
        df.withColumn("dq_type_error", not_null(type_err))
        .withColumn("dq_out_of_range", not_null(oor))
        .withColumn("dq_missing", not_null(missing))
    )
    for m, expr in cleaned_cols.items():
        df = df.withColumn(m, expr)

    all_metrics_null = F.lit(True)
    for m in METRICS:
        all_metrics_null = all_metrics_null & F.col(m).isNull()

    df = df.withColumn(
        "reject_reason",
        F.when(F.col("sensor_id").isNull() | ~F.col("sensor_id").rlike(r"^S\d{2}$"), "invalid_sensor_id")
        .when(F.col("room_id").isNull() | ~F.col("room_id").isin(VALID_ROOMS), "invalid_room_id")
        .when(F.col("event_ts").isNull(), "invalid_timestamp")
        .when(F.col("event_ts") > F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"), "future_timestamp")
        .when(all_metrics_null, "no_valid_metric"),
    ).withColumn("is_rejected", F.col("reject_reason").isNotNull())

    return (
        df.withColumn("floor", F.col("floor").cast("int"))
        .withColumn("seq", F.col("seq").cast("long"))
        .withColumn("ingest_ts", F.to_timestamp("_ingest_ts"))
    )


# ---------------------------------------------------------------------------
# PostgreSQL helper
# ---------------------------------------------------------------------------
@contextmanager
def pg_conn():
    conn = psycopg2.connect(**PG, connect_timeout=10, options="-c timezone=UTC")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def dq_status(pass_rate: float) -> str:
    if pass_rate >= 0.95:
        return "PASS"
    if pass_rate >= 0.90:
        return "WARN"
    return "FAIL"
