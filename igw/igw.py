"""IGW — IoT Gateway (ADR-01).

Accepts readings via two protocol adapters (HTTP and a pseudo-MQTT/TCP line
protocol), normalises each into the canonical envelope, and publishes to the
Kafka topic `sensor.readings`. No downstream service sees the raw protocol.
"""
import json, os, socket, threading
from flask import Flask, request, jsonify
from confluent_kafka import Producer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "sensor.readings"
producer = Producer({"bootstrap.servers": KAFKA, "linger.ms": 5})

REQUIRED = ("sensor_id", "sensor_type", "value", "unit", "timestamp")


def canonicalise(raw, source_protocol):
    """Translate any adapter input into the canonical envelope."""
    env = {
        "node_id": raw["sensor_id"],
        "sensor_type": raw.get("sensor_type", "air_quality"),
        "timestamp": raw["timestamp"],
        "values": {"aqi": raw["value"], "pm25": raw.get("pm25"), "co2": raw.get("co2")},
        "unit": raw.get("unit", "AQI"),
        "location": raw.get("location"),
        "source_protocol": source_protocol,
    }
    return env


def publish(envelope):
    producer.produce(TOPIC, key=envelope["node_id"].encode(),
                     value=json.dumps(envelope).encode())
    producer.poll(0)


# ── HTTP adapter ───────────────────────────────────────────────────────────
app = Flask(__name__)


@app.post("/ingest/http")
def http_adapter():
    d = request.get_json(silent=True) or {}
    if not all(k in d for k in ("sensor_id", "value", "timestamp")):
        return jsonify(error="missing fields"), 400
    publish(canonicalise(d, "HTTP"))
    return jsonify(status="queued"), 202


# ── MQTT-style line adapter (pseudo-MQTT: newline-delimited JSON over TCP) ──
def line_adapter(port=1883):
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("0.0.0.0", port)); s.listen(8)
    print(f"IGW MQTT-style adapter listening on :{port}", flush=True)
    while True:
        conn, _ = s.accept()
        threading.Thread(target=_handle_conn, args=(conn,), daemon=True).start()


def _handle_conn(conn):
    with conn, conn.makefile("r") as f:
        for line in f:
            try:
                d = json.loads(line.strip())
                if all(k in d for k in ("sensor_id", "value", "timestamp")):
                    publish(canonicalise(d, "MQTT"))
            except (ValueError, KeyError):
                continue


if __name__ == "__main__":
    threading.Thread(target=line_adapter, daemon=True).start()
    app.run(host="0.0.0.0", port=5060)
