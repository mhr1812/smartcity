"""Simulator — 5 air-quality sensor nodes (Task 4 feature).

Protocol mix exercises ADR-01:
    AQ-001, AQ-002     → HTTP POST to IGW (protocol adapter A)
    AQ-004, AQ-005     → pseudo-MQTT line-JSON over TCP (protocol adapter B)
    AQ-003             → outdoor / low-power node: edge-aggregates 6 readings
                         locally into one MQTT transmission (NFR-07 duty-cycle);
                         deliberately breaches AQI=180 every 30s.
"""
import json, os, random, socket, sys, threading, time
from datetime import datetime, timezone
import requests

IGW_HTTP = os.getenv("IGW_HTTP_URL", "http://localhost:5060/ingest/http")
IGW_MQTT = (os.getenv("IGW_MQTT_HOST", "localhost"), int(os.getenv("IGW_MQTT_PORT", "1883")))
INTERVAL = 5


def envelope(sid, location, aqi):
    return {
        "sensor_id": sid,
        "sensor_type": "air_quality",
        "location": location,
        "value": aqi,
        "aqi": aqi,
        "pm25": round(random.uniform(10, 60), 1),
        "co2": random.randint(380, 500),
        "unit": "AQI",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def send_http(sid, location):
    while True:
        try:
            requests.post(IGW_HTTP, json=envelope(sid, location,
                          random.randint(40, 120)), timeout=2)
            print(f"[{sid} HTTP] sent", flush=True)
        except requests.RequestException as e:
            print(f"[{sid}] http fail: {e}", flush=True)
        time.sleep(INTERVAL)


def send_mqtt(sid, location, batch=False):
    """Regular MQTT or edge-aggregated MQTT (batch of 6, every 30s)."""
    tick = 0
    while True:
        try:
            s = socket.create_connection(IGW_MQTT, timeout=2)
            with s:
                if batch:
                    # edge-aggregates 6 local readings into one radio burst,
                    # demonstrating NFR-07 low-power duty-cycling.
                    for i in range(6):
                        aqi = random.randint(155, 195) if (tick % 6 == 0 and i == 0) else random.randint(40, 120)
                        s.sendall((json.dumps(envelope(sid, location, aqi)) + "\n").encode())
                    print(f"[{sid} MQTT-batch] 6 readings sent", flush=True)
                else:
                    s.sendall((json.dumps(envelope(sid, location,
                               random.randint(40, 120))) + "\n").encode())
                    print(f"[{sid} MQTT] sent", flush=True)
        except OSError as e:
            print(f"[{sid}] mqtt fail: {e}", flush=True)
        tick += 1
        time.sleep(30 if batch else INTERVAL)


if __name__ == "__main__":
    jobs = [
        threading.Thread(target=send_http, args=("AQ-001", "Block A"), daemon=True),
        threading.Thread(target=send_http, args=("AQ-002", "Block B"), daemon=True),
        threading.Thread(target=send_mqtt, args=("AQ-003", "Outdoor-N"), kwargs={"batch": True}, daemon=True),
        threading.Thread(target=send_mqtt, args=("AQ-004", "Block D"), daemon=True),
        threading.Thread(target=send_mqtt, args=("AQ-005", "Block E"), daemon=True),
    ]
    for t in jobs:
        t.start()
    print("simulator: 5 sensors running (HTTP x2, MQTT x2, MQTT-batch/edge x1)", flush=True)
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        sys.exit(0)
