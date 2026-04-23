"""VDS — Visualisation and Dashboard Service.

Consumes `sensor.readings` from Kafka and pushes each envelope to connected
browsers via Server-Sent Events (SSE). No polling; the dashboard reacts within
milliseconds of the SPE/IGW pipeline producing the event.
"""
import json, os, queue, threading
from flask import Flask, Response, send_from_directory
from flask_cors import CORS
from confluent_kafka import Consumer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DASHBOARD_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dashboard"))

app = Flask(__name__)
CORS(app)

subscribers = []   # list[queue.Queue]
sub_lock = threading.Lock()


def kafka_loop():
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"vds-{os.getpid()}",
                  "auto.offset.reset": "latest"})
    c.subscribe(["sensor.readings"])
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        payload = msg.value().decode()
        with sub_lock:
            n = len(subscribers)
            dead = []
            for q in subscribers:
                try:
                    q.put_nowait(payload)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                subscribers.remove(q)
        try:
            env = json.loads(payload)
            print(f"VDS: fanned out {env.get('node_id')} AQI={env.get('values',{}).get('aqi')} -> {n} SSE subscriber(s)", flush=True)
        except Exception:
            pass


@app.get("/stream")
def stream():
    q = queue.Queue(maxsize=200)
    with sub_lock:
        subscribers.append(q)

    def gen():
        try:
            while True:
                payload = q.get()
                yield f"data: {payload}\n\n"
        finally:
            with sub_lock:
                if q in subscribers:
                    subscribers.remove(q)

    return Response(gen(), mimetype="text/event-stream")


@app.get("/")
def index():
    return send_from_directory(DASHBOARD_DIR, "index.html")


if __name__ == "__main__":
    threading.Thread(target=kafka_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=5070, threaded=True)
