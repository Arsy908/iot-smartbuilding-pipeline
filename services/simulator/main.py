"""
SmartBuilding IoT Sensor Simulator
==================================
Mensimulasikan 20 sensor lingkungan (5 ruangan x 4 sensor) yang mengirim data
suhu, kelembapan, CO2, PM2.5, cahaya, dan baterai via MQTT (QoS 1).

Pola data dibuat realistis (siklus harian, okupansi jam kantor), dan simulator
SENGAJA menyisipkan data kotor agar tahap Data Quality dapat didemonstrasikan:
  - missing      : salah satu metrik bernilai null
  - duplicate    : pesan yang sama dikirim dua kali (msg_id sama)
  - out_of_range : nilai tidak masuk akal secara fisik (mis. suhu 999)
  - bad_ts       : format timestamp salah / tidak standar
  - schema       : field wajib hilang / tipe data salah
  - corrupt      : payload bukan JSON (akan masuk Dead Letter Queue)
  - offline      : sensor berhenti mengirim selama 30-120 detik
"""
import json
import logging
import math
import os
import random
import signal
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [simulator] %(message)s",
)
log = logging.getLogger("simulator")

# ----------------------------------------------------------------------------
# Konfigurasi (dari environment)
# ----------------------------------------------------------------------------
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
INTERVAL = float(os.getenv("PUBLISH_INTERVAL_SEC", "2"))
ANOMALY_ROOM = os.getenv("ANOMALY_ROOM", "").strip().upper()

RATES = {
    "missing": float(os.getenv("DIRTY_MISSING_RATE", "0.03")),
    "duplicate": float(os.getenv("DIRTY_DUPLICATE_RATE", "0.02")),
    "out_of_range": float(os.getenv("DIRTY_OUT_OF_RANGE_RATE", "0.01")),
    "bad_ts": float(os.getenv("DIRTY_BAD_TIMESTAMP_RATE", "0.01")),
    "schema": float(os.getenv("DIRTY_SCHEMA_RATE", "0.005")),
    "corrupt": float(os.getenv("DIRTY_CORRUPT_RATE", "0.002")),
}
OFFLINE_RATE = float(os.getenv("OFFLINE_RATE", "0.0005"))

WIB = timezone(timedelta(hours=7))

# room_id: (floor, capacity, base_temperature, room_type)  -- sama dengan dwh.dim_location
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
METRICS = ["temperature", "humidity", "co2", "pm25", "light"]

running = True
stats = Counter()


def _stop(signum, _frame):
    global running
    log.info("Signal %s diterima, menghentikan simulator...", signum)
    running = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


# ----------------------------------------------------------------------------
# Model data sensor
# ----------------------------------------------------------------------------
def occupancy(now_wib: datetime, room_type: str) -> float:
    """Tingkat okupansi 0..1 berdasarkan jam kantor (Senin-Jumat 07-17 WIB)."""
    if room_type == "server_room":
        return 0.0
    h = now_wib.hour + now_wib.minute / 60
    if now_wib.weekday() < 5 and 7 <= h < 17:
        return 0.35 + 0.55 * math.sin(math.pi * (h - 7) / 10)
    return 0.03


def generate_reading(sensor: dict, state: dict, now_utc: datetime) -> dict:
    room_id = sensor["room_id"]
    floor, capacity, base_temp, room_type = ROOMS[room_id]
    now_wib = now_utc.astimezone(WIB)
    occ = occupancy(now_wib, room_type)
    h = now_wib.hour + now_wib.minute / 60
    office_hours = now_wib.weekday() < 5 and 7 <= h < 17

    temperature = base_temp + 1.5 * math.sin(2 * math.pi * (h - 9) / 24) + occ * 2.5 + random.gauss(0, 0.3)
    humidity = 65 - (temperature - 26) * 2 + random.gauss(0, 2)
    co2 = 420 + occ * capacity * 20 + random.gauss(0, 15)
    pm25 = max(1.0, 18 + 6 * math.sin(2 * math.pi * (h - 7) / 24) + random.gauss(0, 3))
    if room_type == "server_room":
        light = 200 + random.gauss(0, 10)
    else:
        light = (450 if office_hours else 25) + random.gauss(0, 20)

    # Skenario anomali (untuk demo alert real-time)
    if ANOMALY_ROOM and room_id == ANOMALY_ROOM:
        temperature += 9 + random.gauss(0, 0.5)
        co2 = 1800 + random.gauss(0, 150)
        pm25 += 60

    state["battery"] = max(5.0, state["battery"] - random.uniform(0.0005, 0.002))
    state["seq"] += 1

    return {
        "msg_id": str(uuid.uuid4()),
        "sensor_id": sensor["sensor_id"],
        "room_id": room_id,
        "floor": floor,
        "ts": now_utc.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "seq": state["seq"],
        "temperature": round(temperature, 2),
        "humidity": round(min(max(humidity, 0), 100), 2),
        "co2": round(max(co2, 380), 1),
        "pm25": round(pm25, 1),
        "light": round(max(light, 0), 1),
        "battery": round(state["battery"], 2),
    }


def inject_dirty(payload: dict):
    """Mengembalikan (payload_bytes, dirty_type). dirty_type None = data bersih."""
    r = random.random
    if r() < RATES["corrupt"]:
        return b"{sensor_id: " + payload["sensor_id"].encode() + b", temp=??? #corrupt", "corrupt"
    if r() < RATES["schema"]:
        variant = random.choice(["drop_sensor", "drop_ts", "wrong_type"])
        if variant == "drop_sensor":
            payload.pop("sensor_id")
        elif variant == "drop_ts":
            payload.pop("ts")
        else:
            payload["temperature"] = "dua puluh lima"
        return json.dumps(payload).encode(), "schema"
    if r() < RATES["bad_ts"]:
        dt = datetime.fromisoformat(payload["ts"].replace("Z", "+00:00")).astimezone(WIB)
        payload["ts"] = random.choice([dt.strftime("%d/%m/%Y %H:%M:%S"), str(int(dt.timestamp()))])
        return json.dumps(payload).encode(), "bad_ts"
    if r() < RATES["out_of_range"]:
        metric, value = random.choice(
            [("temperature", 999.0), ("temperature", -40.0), ("humidity", 150.0), ("co2", -50.0), ("pm25", 5000.0)]
        )
        payload[metric] = value
        return json.dumps(payload).encode(), "out_of_range"
    if r() < RATES["missing"]:
        payload[random.choice(METRICS)] = None
        return json.dumps(payload).encode(), "missing"
    return json.dumps(payload).encode(), None


# ----------------------------------------------------------------------------
# MQTT
# ----------------------------------------------------------------------------
def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        log.info("Terhubung ke MQTT broker %s:%s", MQTT_HOST, MQTT_PORT)
    else:
        log.error("Gagal terhubung ke MQTT: %s", reason_code)


def on_disconnect(client, userdata, flags, reason_code, properties):
    log.warning("Terputus dari MQTT broker (%s), mencoba reconnect otomatis...", reason_code)


def build_client() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"simulator-{uuid.uuid4().hex[:8]}")
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    while running:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            break
        except OSError as exc:
            log.warning("Broker belum siap (%s), retry 3 detik...", exc)
            time.sleep(3)
    client.loop_start()
    return client


def main():
    log.info(
        "Simulator mulai: %d sensor, interval %.2fs, anomaly_room=%s, rates=%s",
        len(SENSORS), INTERVAL, ANOMALY_ROOM or "-", RATES,
    )
    client = build_client()
    states = {s["sensor_id"]: {"battery": random.uniform(70, 100), "seq": 0, "offline_until": 0.0} for s in SENSORS}
    last_report = time.time()

    while running:
        tick = time.time()
        now_utc = datetime.now(timezone.utc)
        for sensor in SENSORS:
            st = states[sensor["sensor_id"]]
            if tick < st["offline_until"]:
                continue
            if random.random() < OFFLINE_RATE:
                duration = random.randint(30, 120)
                st["offline_until"] = tick + duration
                stats["offline_events"] += 1
                log.warning("Sensor %s OFFLINE selama %ds (simulasi gangguan)", sensor["sensor_id"], duration)
                continue

            payload = generate_reading(sensor, st, now_utc)
            data, dirty = inject_dirty(payload)
            topic = f"building/floor{sensor['floor']}/{sensor['room_id']}/{sensor['sensor_id']}"
            client.publish(topic, data, qos=1)
            stats["published"] += 1
            if dirty:
                stats[dirty] += 1
            if random.random() < RATES["duplicate"]:
                client.publish(topic, data, qos=1)
                stats["published"] += 1
                stats["duplicate"] += 1

        if tick - last_report >= 30:
            log.info("Statistik kumulatif: %s", dict(stats))
            last_report = tick

        time.sleep(max(0.0, INTERVAL - (time.time() - tick)))

    client.loop_stop()
    client.disconnect()
    log.info("Simulator berhenti. Statistik akhir: %s", dict(stats))


if __name__ == "__main__":
    main()
