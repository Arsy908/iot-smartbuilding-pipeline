# Aturan Transformasi dan Data Quality

Semua aturan ini didefinisikan pada satu modul bersama ([common.py](../spark/jobs/common.py)) sehingga proses **streaming** dan **batch** menghasilkan kualitas data yang konsisten.

## 1. Standarisasi & Cleaning

| Masalah | Kondisi data mentah | Penanganan |
|---|---|---|
| Format timestamp tidak konsisten | ISO-8601 UTC (`...Z`), epoch 10 digit, atau `dd/MM/yyyy HH:mm:ss` (WIB) | Semua dinormalisasi menjadi `event_ts` bertipe `TIMESTAMP` (UTC). Sumber format dicatat di kolom `ts_format`. |
| Tipe data salah | Nilai numerik berupa teks (mis. `"dua puluh lima"`) | Field JSON dibaca sebagai string lebih dulu; nilai yang gagal di-cast ke `double` dicatat di `dq_type_error` lalu dijadikan `NULL`. |
| Nilai di luar rentang fisik | Suhu `999` / `-40`, kelembapan `150`, CO₂ `-50`, PM2.5 `5000` | Dicatat di `dq_out_of_range` lalu dijadikan `NULL` agar tidak merusak agregat (rata-rata/maksimum). |
| Missing value | Salah satu metrik bernilai `null` | Dicatat di `dq_missing`; record tetap dipertahankan selama masih ada metrik lain yang valid, dan agregasi mengabaikan `NULL`. |
| Duplikat | Pesan dengan `msg_id` sama dikirim >1 kali (QoS 1 / retry) | Stream: `dropDuplicates(["msg_id", "event_ts"])` dengan watermark 2 menit. Batch: deduplikasi per `msg_id`. |
| Payload corrupt (bukan JSON) | JSON terpotong/rusak | Ditangkap di `mqtt-kafka-bridge` dan dialihkan ke Dead Letter Queue Kafka `sensor.dlq`. |

## 2. Rentang Nilai Valid

| Metrik | Minimum | Maksimum | Satuan |
|---|---:|---:|---|
| `temperature` | -20.0 | 60.0 | °C |
| `humidity` | 0.0 | 100.0 | % RH |
| `co2` | 300.0 | 10000.0 | ppm |
| `pm25` | 0.0 | 1000.0 | µg/m³ |
| `light` | 0.0 | 100000.0 | lux |
| `battery` | 0.0 | 100.0 | % |

## 3. Aturan Penolakan Record (Quarantine)

Record ditolak (`is_rejected = true`) dan dipindahkan ke `s3a://iot-raw/rejected/` jika memenuhi salah satu kondisi:
1. `invalid_sensor_id`: `sensor_id` kosong atau tidak sesuai pola `^S\d{2}$`.
2. `invalid_room_id`: `room_id` kosong atau bukan anggota ruangan terdaftar (`R101`, `R102`, `R201`, `R202`, `R301`).
3. `invalid_timestamp`: `ts` kosong atau tidak dapat di-parse.
4. `future_timestamp`: `event_ts` lebih dari 5 menit di masa depan.
5. `no_valid_metric`: seluruh 5 metrik utama bernilai `NULL` setelah cleaning.

## 4. Evaluasi Skor Kualitas Data (`ops.dq_report`)

Setiap micro-batch (streaming) dan eksekusi batch menulis 6 indikator ke `ops.dq_report`:
- `record_accepted`, `timestamp_iso8601`, `metrics_in_range`, `metrics_type_valid`, `metrics_complete`, `msg_id_unique`.
- Status: **PASS** (`pass_rate ≥ 0.95`), **WARN** (`0.90 ≤ pass_rate < 0.95`), **FAIL** (`pass_rate < 0.90`).

## 5. Ambang Batas Alert Real-time (Rata-rata 1 Menit)

| Metrik | Warning | Critical | Catatan |
|---|---:|---:|---|
| `temperature` (ruang biasa) | > 30 °C | > 33 °C | Kenyamanan termal |
| `temperature` (`R301` Ruang Server) | > 25 °C | > 28 °C | Standar pendinginan perangkat server |
| `co2` | > 1000 ppm | > 1500 ppm | Ambang ventilasi ASHRAE |
| `pm25` | > 55 µg/m³ | > 150 µg/m³ | Ambang udara tidak sehat (ISPU/WHO) |
