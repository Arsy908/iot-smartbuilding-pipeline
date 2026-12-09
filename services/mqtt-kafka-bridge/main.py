"""
MQTT -> Kafka Bridge
====================
Subscribe ke topic MQTT `building/#`, menambahkan metadata ingestion, lalu
meneruskan pesan ke Kafka topic `sensor.raw` (key = sensor_id agar urutan per
sensor terjaga dalam satu partisi).

- Payload yang bukan JSON valid dikirim ke Dead Letter Queue `sensor.dlq`.
- Validasi isi (range, null, duplikat) TIDAK dilakukan di sini, melainkan di
  tahap processing (Spark) -> raw data tetap tersimpan apa adanya.
- Producer memakai acks=all + idempotence; saat Kafka down, pesan di-buffer
  di memori dan dikirim ulang otomatis (hingga message.timeout.ms).
- Metrics Prometheus diekspos di :8000/metrics.
"""
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [bridge] %(message)s",
)
log = logging.getLogger("bridge")

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "building/#")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")
TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "sensor.dlq")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------
M_RECEIVED = Counter("bridge_mqtt_messages_received_total", "Pesan MQTT yang diterima")
M_PRODUCED = Counter("bridge_kafka_messages_delivered_total", "Pesan yang berhasil diterima Kafka", ["topic"])
M_FAILED = Counter("bridge_kafka_delivery_failed_total", "Pesan yang gagal dikirim ke Kafka", ["topic"])
M_DLQ = Counter("bridge_dlq_messages_total", "Pesan yang dialihkan ke DLQ", ["reason"])
M_QUEUE = Gauge("bridge_producer_queue_length", "Jumlah pesan menunggu di buffer producer")
M_MQTT_UP = Gauge("bridge_mqtt_connected", "1 jika terhubung ke MQTT broker")
M_LATENCY = Histogram(
    "bridge_kafka_delivery_latency_seconds",
    "Waktu dari pesan diterima MQTT sampai di-ack Kafka",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
)

running = True


def _stop(signum, _frame):
    global running
    log.info("Signal %s diterima, menghentikan bridge...", signum)
    running = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "client.id": "mqtt-kafka-bridge",
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 20,
    "compression.type": "lz4",
    "message.timeout.ms": 300000,          # retry hingga 5 menit saat Kafka down
    "queue.buffering.max.messages": 200000,
})


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_delivery_cb(topic: str, t_received: float):
    def _cb(err, msg):
        if err is not None:
            M_FAILED.labels(topic=topic).inc()
            log.error("Delivery GAGAL ke %s: %s", topic, err)
        else:
            M_PRODUCED.labels(topic=topic).inc()
            M_LATENCY.observe(time.time() - t_received)
    return _cb


def produce(topic: str, key: str, value: str, t_received: float):
    for attempt in range(3):
        try:
            producer.produce(topic, key=key, value=value, on_delivery=make_delivery_cb(topic, t_received))
            producer.poll(0)
            return
        except BufferError:
            log.warning("Buffer producer penuh, menunggu (attempt %d)...", attempt + 1)
            producer.poll(1)
    M_FAILED.labels(topic=topic).inc()
    log.error("Pesan dibuang karena buffer penuh (key=%s)", key)


def send_to_dlq(reason: str, raw: bytes, mqtt_topic: str, error: str, t_received: float):
    M_DLQ.labels(reason=reason).inc()
    envelope = {
        "reason": reason,
        "error": error,
        "raw_payload": raw.decode("utf-8", errors="replace"),
        "_mqtt_topic": mqtt_topic,
        "_ingest_ts": now_iso(),
    }
    produce(TOPIC_DLQ, "dlq", json.dumps(envelope), t_received)
    log.warning("Pesan ke DLQ (%s) dari %s: %s", reason, mqtt_topic, error)


# ---------------------------------------------------------------------------
# MQTT callbacks
# ---------------------------------------------------------------------------
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        M_MQTT_UP.set(1)
        client.subscribe(MQTT_TOPIC, qos=1)
        log.info("Terhubung ke MQTT %s:%s, subscribe '%s'", MQTT_HOST, MQTT_PORT, MQTT_TOPIC)
    else:
        log.error("Koneksi MQTT ditolak: %s", reason_code)


def on_disconnect(client, userdata, flags, reason_code, properties):
    M_MQTT_UP.set(0)
    log.warning("Terputus dari MQTT (%s), reconnect otomatis...", reason_code)


def on_message(client, userdata, message):
    t_received = time.time()
    M_RECEIVED.inc()
    raw = message.payload
    try:
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("payload bukan JSON object")
    except Exception as exc:  # noqa: BLE001
        send_to_dlq("invalid_json", raw, message.topic, str(exc), t_received)
        return

    data["_mqtt_topic"] = message.topic
    data["_ingest_ts"] = now_iso()
    key = str(data.get("sensor_id") or message.topic.rsplit("/", 1)[-1])
    produce(TOPIC_RAW, key, json.dumps(data), t_received)


def main():
    start_http_server(METRICS_PORT)
    log.info("Metrics Prometheus di :%d/metrics, Kafka=%s", METRICS_PORT, KAFKA_BOOTSTRAP)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mqtt-kafka-bridge")
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    while running:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            break
        except OSError as exc:
            log.warning("MQTT belum siap (%s), retry 3 detik...", exc)
            time.sleep(3)
    client.loop_start()

    last_log = time.time()
    while running:
        producer.poll(0.5)
        M_QUEUE.set(len(producer))
        if time.time() - last_log >= 30:
            log.info(
                "received=%d delivered_raw=%d dlq=%d queue=%d",
                M_RECEIVED._value.get(),
                M_PRODUCED.labels(topic=TOPIC_RAW)._value.get(),
                sum(s.value for m in M_DLQ.collect() for s in m.samples if s.name.endswith("_total")),
                len(producer),
            )
            last_log = time.time()

    client.loop_stop()
    client.disconnect()
    remaining = producer.flush(10)
    log.info("Bridge berhenti. Pesan belum terkirim: %d", remaining)


if __name__ == "__main__":
    main()
