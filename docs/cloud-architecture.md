# Rancangan Deployment di Lingkungan Cloud (Cloud Architecture)

Dokumen ini menjelaskan bagaimana arsitektur lokal berbasis Docker Compose pada proyek **SmartBuilding IoT** dapat dimigrasikan ke lingkungan cloud (**AWS** maupun **Google Cloud Platform**) tanpa mengubah logika inti pemrosesan data, karena seluruh komponen menggunakan standar terbuka (*MQTT, Kafka API, S3 API, PostgreSQL SQL, Prometheus*).

## 1. Pemetaan Komponen Lokal ke Managed Services Cloud

| Layer | Implementasi Lokal (Docker Compose) | Pemetaan AWS | Pemetaan Google Cloud (GCP) |
|---|---|---|---|
| **Edge / IoT Ingestion** | Eclipse Mosquitto + MQTT-Kafka Bridge | **AWS IoT Core** (MQTT + Rules Engine) | **EMQX Cloud / GKE Mosquitto** + Pub/Sub |
| **Message Broker / Stream** | Apache Kafka (KRaft) | **Amazon MSK** (Managed Streaming for Kafka) | **Google Cloud Managed Service for Apache Kafka** (atau Pub/Sub) |
| **Stream & Batch Processing** | Apache Spark Standalone (PySpark) | **Amazon EMR Serverless** / AWS Glue | **Cloud Dataproc Serverless** |
| **Data Lake (Bronze & Silver)** | Silo / MinIO (S3-compatible) | **Amazon S3** (Lifecycle policy: Standard → Glacier) | **Cloud Storage (GCS)** |
| **Data Warehouse (Gold)** | PostgreSQL 16 (Star Schema) | **Amazon RDS PostgreSQL** + **Redshift** (skala besar) | **Cloud SQL PostgreSQL** + **BigQuery** (skala besar) |
| **Workflow Orchestration** | Apache Airflow 2.10 | **Amazon MWAA** (Managed Workflows for Apache Airflow) | **Cloud Composer** |
| **Data Serving API** | FastAPI (Container) | **AWS App Runner / ECS Fargate** + API Gateway | **Cloud Run** + API Gateway |
| **Monitoring & Dashboard** | Prometheus + Grafana | **Amazon Managed Prometheus + Managed Grafana** + CloudWatch | **Cloud Monitoring + Managed Prometheus + Grafana Cloud** |
| **Secret & Network Security** | `.env` + Docker `edge-net`/`core-net` | **AWS Secrets Manager**, IAM Roles, VPC Private Subnets | **Secret Manager**, IAM Service Accounts, VPC Private Subnets |

## 2. Alasan Arsitektur Siap Cloud (*Cloud-Ready*)

1. **Kompatibilitas API S3 (`s3a://`)**: Job PySpark (`stream_processor.py` dan `batch_etl.py`) membaca dan menulis data lake menggunakan protokol S3A. Untuk berpindah ke Amazon S3, cukup mengganti `S3_ENDPOINT` dan menggunakan IAM Role (*Instance Profile*) tanpa mengubah kode transformasi.
2. **Pemisahan Compute dan Storage**: Spark tidak menyimpan data permanen di disk worker; seluruh Bronze dan Silver Parquet tersimpan di object storage. Node Spark dapat di-*autoscale* naik saat beban tinggi dan dimatikan saat *idle* (menghemat biaya).
3. **Kontainerisasi Penuh**: Layanan kustom (`simulator`, `mqtt-kafka-bridge`, `api`, `spark`, `airflow`) sudah dibungkus *Dockerfile* non-root yang siap didorong ke Amazon ECR / Artifact Registry dan dijalankan di ECS/GKE/Cloud Run.
4. **Segmentasi Jaringan**: Pemisahan `edge-net` dan `core-net` di Docker Compose mencerminkan pemisahan **Public/Edge Subnet** (hanya menerima koneksi TLS MQTT dari perangkat gedung) dan **Private Subnet** (Kafka, Spark, Database, Airflow yang tidak terekspos ke internet publik).
5. **Keamanan Produksi di Cloud**:
   - Mengaktifkan **TLS/SSL (mTLS X.509)** untuk koneksi sensor IoT ke broker MQTT serta **SASL/SCRAM + TLS** untuk Kafka.
   - Memindahkan seluruh kredensial dari `.env` ke **Secrets Manager** dengan rotasi otomatis.
   - Enkripsi *at-rest* menggunakan KMS pada bucket S3/GCS dan volume RDS/Cloud SQL.
   - Menggunakan *reverse proxy* / API Gateway dengan HTTPS, *rate limiting*, dan WAF di depan FastAPI & Grafana.
