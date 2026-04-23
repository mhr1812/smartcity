"""Baseline monolithic architecture (alternative pattern for §4.9 comparison).

Single Flask process doing ingest, validation, SQLite insert, threshold
evaluation, and console alert synchronously within one HTTP request. Dashboard
polls GET /readings every 3s (not included here — not needed for benchmarking).

Contrast with the event-driven prototype where IGW returns 202 immediately and
persistence/alerting happen on background consumers.
"""
import os, sqlite3, time
from flask import Flask, request, jsonify

DB = os.path.join(os.path.dirname(__file__), "readings.db")
THRESHOLD = float(os.getenv("AQI_THRESHOLD", "150"))
PORT = int(os.getenv("PORT", "5055"))

app = Flask(__name__)


def db():
    c = sqlite3.connect(DB); c.row_factory = sqlite3.Row; return c


def init_db():
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS readings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor_id TEXT NOT NULL, location TEXT,
            aqi REAL, pm25 REAL, co2 REAL, timestamp TEXT,
            alert_triggered INTEGER DEFAULT 0)""")


@app.post("/sensor-data")
def ingest():
    """Synchronous: validate -> SQLite insert -> threshold -> (alert) -> 201."""
    d = request.get_json(silent=True) or {}
    required = ("sensor_id", "aqi", "pm25", "co2", "timestamp")
    if not all(k in d for k in required):
        return jsonify(error="missing fields"), 400
    aqi = float(d["aqi"])
    breach = 1 if aqi > THRESHOLD else 0
    with db() as c:
        c.execute("""INSERT INTO readings
                     (sensor_id, location, aqi, pm25, co2, timestamp, alert_triggered)
                     VALUES (?, ?, ?, ?, ?, ?, ?)""",
                  (d["sensor_id"], d.get("location"), aqi,
                   float(d["pm25"]), float(d["co2"]), d["timestamp"], breach))
    if breach:
        print(f"ALERT: Sensor {d['sensor_id']} crossed threshold. AQI = {aqi}", flush=True)
    return jsonify(status="ok"), 201


@app.get("/readings")
def readings():
    with db() as c:
        rows = c.execute("SELECT * FROM readings ORDER BY id DESC LIMIT 20").fetchall()
    return jsonify([dict(r) for r in rows])


if __name__ == "__main__":
    init_db()
    app.run(host="0.0.0.0", port=PORT, threaded=True)
