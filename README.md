# SmartBuilding IoT – End-to-End Data Engineering Pipeline

Final Project **Pemrosesan dan Infrastruktur Data** – Program Studi Teknik Komputer

Pipeline data end-to-end untuk monitoring kualitas lingkungan gedung: suhu, kelembapan, CO₂, PM2.5, dan cahaya dari 20 sensor IoT di 5 ruangan.

```
Simulator IoT ─MQTT─► Mosquitto ─► MQTT-Kafka Bridge ─► Kafka ─► Spark (stream & batch) ─► MinIO / PostgreSQL ─► FastAPI / Grafana
                                                         Airflow (orkestrasi) · Prometheus (monitoring)
```

## Status Implementasi
- [x] **Tahap 1**: Ingestion & storage (Mosquitto, Kafka, MinIO/Silo, PostgreSQL, simulator, bridge)
- [x] **Tahap 2**: Spark Standalone Cluster & Structured Streaming (Bronze lake, agregat 1 menit, alert, DQ monitor)
- [x] **Tahap 3**: Batch ETL, Data Quality batch, Open-Meteo REST API, Historical CSV backfill, Apache Airflow
- [x] **Tahap 4**: FastAPI REST API (`X-API-Key` + `readonly_user`), Prometheus + exporters, Grafana (2 dashboard otomatis)
- [x] **Tahap 5**: Skrip pengujian otomatis 6 aspek (`tests/run_tests.ps1`), arsitektur cloud, panduan demo

## Struktur Repository
```
.
├── docker-compose.yml          # definisi seluruh layanan
├── .env.example                # template konfigurasi & credential (salin ke .env)
├── config/
│   ├── mosquitto/              # konfigurasi MQTT broker
│   └── minio/                  # policy akses data lake
├── sql/init/                   # skema database + role (otomatis saat pertama kali jalan)
└── services/
    ├── simulator/              # generator data 20 sensor IoT (+ injeksi data kotor)
    └── mqtt-kafka-bridge/      # penerus MQTT -> Kafka (+ DLQ + metrics)
```

## Prasyarat
- Docker Desktop (WSL2) dengan alokasi RAM minimal 8 GB
- Git

## Cara Menjalankan
```powershell
git clone <url-repo> ; cd iot-smartbuilding-pipeline
Copy-Item .env.example .env      # lalu edit .env dan ganti semua password
docker compose up -d --build
docker compose ps
```

## Akses Layanan (hanya dari localhost)
| Layanan | URL | Login |
|---|---|---|
| Grafana Dashboard | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| FastAPI Docs (Swagger) | http://localhost:8000/docs | Header `X-API-Key` (`API_KEY`) |
| Prometheus | http://localhost:9090 | – |
| Airflow UI | http://localhost:8088 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Kafka UI | http://localhost:8080 | `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` |
| Spark Master UI | http://localhost:8081 | – |
| Spark Stream Driver UI | http://localhost:8082 | – |
| MinIO/Silo Console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Bridge metrics | http://localhost:8001/metrics | – |
| Spark Stream metrics | http://localhost:8002/metrics | – |
| PostgreSQL | localhost:5432 | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| MQTT | localhost:1883 | `MQTT_DEVICE_USER` (khusus publish) |

## Sumber & Format Data
Topic MQTT: `building/floor{n}/{room_id}/{sensor_id}`, QoS 1, setiap 2 detik per sensor (sekitar 10 pesan/detik).

```json
{"msg_id":"uuid","sensor_id":"S05","room_id":"R102","floor":1,"ts":"2026-12-09T14:00:00.000Z",
 "seq":42,"temperature":27.31,"humidity":61.2,"co2":812.4,"pm25":19.3,"light":455.0,"battery":88.12}
```

Data kotor yang sengaja disisipkan untuk menguji data quality:

| Jenis | Rate | Contoh |
|---|---|---|
| missing | 3% | `"co2": null` |
| duplicate | 2% | pesan dengan `msg_id` sama dikirim 2× |
| out_of_range | 1% | `temperature: 999` |
| bad timestamp | 1% | `"09/12/2026 21:00:00"` atau epoch |
| schema error | 0.5% | `sensor_id` hilang, tipe data salah |
| corrupt | 0.2% | bukan JSON → Kafka `sensor.dlq` |
| offline | acak | sensor diam 30–120 detik |

## Keamanan yang Diterapkan (Tahap 1)
- MQTT: `allow_anonymous false`, password per perangkat, dan **ACL** (device hanya boleh *publish*, bridge hanya boleh *subscribe*).
- Segmentasi jaringan: `edge-net` (perangkat) terpisah dari `core-net` (data platform). Simulator tidak bisa menjangkau Kafka atau DB.
- Semua port di-bind ke `127.0.0.1`.
- PostgreSQL: role `etl_writer` (tulis) dan `readonly_user` (baca saja, untuk Grafana/API).
- MinIO: user ETL dengan policy terbatas pada bucket `iot-raw` dan `iot-clean`.
- Credential hanya di `.env`, yang tidak di-commit. Container aplikasi berjalan sebagai non-root.

## Pengujian Otomatis (6 Aspek)
```powershell
.\tests\run_tests.ps1
```
Skrip ini menguji **Functional, Integration, Data Quality, Performance, Failure Handling, dan Security**, lalu menyimpan hasilnya ke `tests/test_report.txt`.

## Dokumentasi Tambahan
- [Aturan Transformasi & Data Quality](docs/data-quality-rules.md)
- [Rancangan Migrasi ke Cloud (AWS / GCP)](docs/cloud-architecture.md)
- [Panduan Demonstrasi & Tanya Jawab](docs/demo-guide.md)

## Perintah Berguna
```powershell
docker compose logs -f simulator mqtt-kafka-bridge   # lihat log
docker compose exec postgres psql -U pgadmin -d iot -c "\dt dwh.*"
docker compose down          # stop (data tetap)
docker compose down -v       # stop + hapus semua data (reset total)
```
