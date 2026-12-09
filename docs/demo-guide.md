# Panduan Presentasi, Demonstrasi Langsung, & Tanya Jawab (5 Anggota)

Dokumen ini disusun agar seluruh ketentuan **Bagian 7 (Presentasi, Demonstrasi, & Tanya Jawab)** terpenuhi dalam durasi ~15 menit dan seluruh 5 anggota memahami alur end-to-end.

## 1. Persiapan 10 Menit Sebelum Sesi Dimulai
1. Pastikan seluruh 17 container berjalan (`docker compose ps`).
2. Pastikan sudah menjalankan `tests/run_tests.ps1` minimal sekali sebelumnya dan semua PASS.
3. Siapkan tab browser yang sudah login:
   - Tab 1: **Grafana** – `http://localhost:3000` (buka Dashboard 1 *Monitoring & Analytics* & Dashboard 2 *Observability & DQ*)
   - Tab 2: **Airflow UI** – `http://localhost:8088`
   - Tab 3: **Spark Master UI** – `http://localhost:8081`
   - Tab 4: **Kafka UI** – `http://localhost:8080`
   - Tab 5: **MinIO/Silo Console** – `http://localhost:9001`
   - Tab 6: **FastAPI Swagger** – `http://localhost:8000/docs`
   - Tab 7: **Prometheus Targets** – `http://localhost:9090/targets`
4. Siapkan 1 jendela PowerShell di folder proyek `iot-smartbuilding-pipeline`.

---

## 2. Alur Demonstrasi Langsung (Checklist 9 Poin Wajib 7C)

| Urutan | Poin Wajib Demo | Aksi di Layar | Penanggung Jawab |
|---|---|---|---|
| 1 | **Sumber data & Ingestion** | Tunjukkan log `simulator` & `mqtt-kafka-bridge`, lalu buka **Kafka UI** (`sensor.raw` & `sensor.dlq` yang menampung JSON rusak). | Anggota A |
| 2 | **Stream Processing + Demo Anomali Real-time** | Buka **Spark Master UI** (`iot-stream-processor`). Aktifkan anomali di Ruang Rapat R202 (perintah di bawah), tunggu ~20–30 detik → grafik CO₂ & suhu R202 di **Grafana** melonjak dan muncul baris **CRITICAL** di tabel *Alert Real-time Terbaru* serta Kafka `sensor.alerts`. | Anggota B |
| 3 | **Data Lake (Raw vs Clean) & Storage** | Buka **Silo Console** (`iot-raw/sensor/`, `iot-raw/rejected/`, `iot-raw/weather/`, `iot-clean/sensor/`) lalu tunjukkan tabel `dwh.fact_sensor_hourly` & `dwh.fact_weather_hourly`. | Anggota C |
| 4 | **ETL, Batch Processing, & Data Quality (Before vs After)** | Tunjukkan tabel `ops.dq_report` & `ops.pipeline_runs` (BEFORE vs AFTER: 23.212 → 22.715, 6 aturan DQ, `anomalies=0` di Gold DWH). | Anggota C |
| 5 | **Workflow Orchestration** | Buka **Airflow UI** → Graph View `iot_hourly_batch_etl` (parallel Weather API + Spark Batch → DQ Gate) → klik **▶ Trigger DAG** untuk membuktikan otomatisasi & Spark batch job muncul di Spark Master UI. | Anggota D |
| 6 | **Data Serving & Visualization** | Tunjukkan 2 dashboard **Grafana** (real-time + tren 7 hari indoor vs outdoor Malang + observabilitas), lalu uji **FastAPI Swagger** (`/api/v1/rooms/current` dan `/api/v1/analytics/hourly`). | Anggota E |
| 7 | **Keamanan, Monitoring, & Logging** | Uji `401 Unauthorized` tanpa `X-API-Key`, uji `readonly_user` ditolak `DELETE`, buka **Prometheus Targets (6/6 UP)** & Dashboard 2 Grafana. | Anggota E |
| 8 | **Demo Skenario Kegagalan & Pemulihan** | Jalankan skenario Kafka down 15 detik (perintah di bawah) → tunjukkan `bridge_producer_queue_length` menampung pesan di memori → nyalakan lagi Kafka → queue turun ke 0 tanpa kehilangan data! | Anggota D / B |

---

## 3. Perintah Siap Copy-Paste Saat Live Demo

### A. Demo Anomali Real-time (Memicu Alert di Ruang Rapat R202)
```powershell
# Aktifkan simulasi anomali CO2 & suhu tinggi pada ruangan R202
$env:ANOMALY_ROOM="R202"; docker compose up -d simulator
# Tunggu 25-40 detik, lalu cek alert di DB & refresh Grafana:
docker compose exec postgres psql -P pager=off -U pgadmin -d iot -c "SELECT window_start, room_id, sensor_id, metric, value, threshold, severity FROM realtime.alerts ORDER BY alert_id DESC LIMIT 10;"
```
Kembalikan ke normal setelah demo:
```powershell
$env:ANOMALY_ROOM=""; docker compose up -d simulator
```

### B. Demo Skenario Kegagalan (Kafka Down & Auto-Recovery)
```powershell
# 1. Hentikan Kafka
docker compose stop kafka
# 2. Tunggu 10 detik, lihat bridge tetap hidup & melakukan buffering di memori:
Start-Sleep 10
(Invoke-WebRequest http://localhost:8001/metrics -UseBasicParsing).Content | Select-String "bridge_producer_queue_length"
# 3. Nyalakan Kafka kembali -> pesan otomatis terkirim tanpa data loss:
docker compose start kafka
Start-Sleep 15
(Invoke-WebRequest http://localhost:8001/metrics -UseBasicParsing).Content | Select-String "bridge_producer_queue_length"
```

---

## 4. Antisipasi Pertanyaan Tanya Jawab Dosen (Untuk Semua Anggota)

1. **Kenapa pakai MQTT DAN Kafka sekaligus? Bukannya cukup salah satu?**
   - MQTT (Mosquitto) adalah protokol ringan (*lightweight*) standar perangkat IoT (ESP32/sensor daya rendah) dengan QoS dan topik hierarkis, tetapi bukan *durable log* untuk pemrosesan data skala besar.
   - Kafka berfungsi sebagai *durable distributed buffer* dengan retensi 7 hari, partisi paralel per `sensor_id`, *replayable offset*, dan integrasi native ke Spark Structured Streaming.
2. **Apa bedanya Stream Processing dan Batch Processing di sistem kalian?**
   - **Stream** (`stream_processor.py`, latency ~2–3 detik): memproses data kontinu per 10 detik untuk kebutuhan operasional segera (agregat 1 menit + deteksi alert suhu/CO₂/PM2.5 + arsip Bronze Parquet).
   - **Batch** (`batch_etl.py`, terjadwal `@hourly` via Airflow): memproses data historis skala besar (Bronze + CSV historis), melakukan deduplikasi global, pengayaan dengan API cuaca eksternal (Open-Meteo), dan mengisi Silver Parquet + Star Schema Gold Warehouse (`dwh.fact_sensor_hourly`) untuk analitik tren jangka panjang.
3. **Kenapa data mentah dipisah dari data bersih (Medallion: Bronze → Silver → Gold)?**
   - `iot-raw` (Bronze) menyimpan data apa adanya agar jika aturan cleaning/bisnis berubah di masa depan, pipeline bisa di-*replay* ulang tanpa kehilangan data asli. `iot-clean` (Silver) menyimpan Parquet tervalidasi, dan PostgreSQL `dwh` (Gold) menyajikan Star Schema yang cepat di-query untuk dashboard & API.
4. **Bagaimana memastikan tidak ada duplikasi jika Spark atau Airflow di-restart?**
   - Stream menggunakan **checkpointing** (disimpan di shared volume `spark-checkpoints`) dan **idempotent UPSERT** (`ON CONFLICT DO UPDATE`) ke `realtime.sensor_agg_1m` & `realtime.alerts`.
   - Batch menggunakan `partitionOverwriteMode=dynamic` pada Silver Parquet dan **UPSERT** pada `dwh.fact_sensor_hourly` & `dwh.fact_weather_hourly`.
5. **Bagaimana kalian menangani data kotor?**
   - Corrupt JSON diisolasi ke Kafka DLQ (`sensor.dlq`) oleh bridge.
   - Schema error / ID tidak valid dikarantina ke `iot-raw/rejected/`.
   - Nilai di luar rentang fisik & salah tipe data dijadikan `NULL` agar tidak merusak rata-rata; format timestamp (ISO/epoch/WIB) dinormalisasi ke UTC; duplikat dibuang via watermark `dropDuplicates` (stream) dan `row_number()` per `msg_id` (batch). Semua dicatat di `ops.dq_report`.
6. **Kenapa pakai Silo (`pgsty/silo`) sebagai pengganti MinIO?**
   - Image resmi `minio/minio` telah dihapus dari Docker Hub. Karena arsitektur kami bergantung pada standar terbuka **S3 API**, kami dapat menggantinya dengan fork komunitas MinIO (`pgsty/silo`) tanpa mengubah satu baris pun kode Spark maupun Airflow.
