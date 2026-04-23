"""API Gateway — third-party data access (FR-09, FR-11, NFR-08, NFR-09).

All external reads of historical sensor data flow through here:
    API key → IAD lookup → role → rate-limit → bounded time-range → InfluxDB.

Roles:
    public      — last 24h, aggregated (1-hour bins)
    researcher  — up to 30 days, raw
"""
import os, time
from collections import defaultdict, deque
from flask import Flask, request, jsonify
from influxdb_client_3 import InfluxDBClient3

INFLUX_HOST = os.getenv("INFLUX_HOST", "http://localhost:8181")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_DB = os.getenv("INFLUX_DB", "smartcity")
RATE_LIMIT = 30      # requests per minute per key
WINDOW = 60.0

# Minimal in-process IAD key store. Production: move to IAD service.
API_KEYS = {
    "public-demo-key-123":     {"role": "public",     "owner": "general-public"},
    "research-demo-key-456":   {"role": "researcher", "owner": "lab-01"},
}

app = Flask(__name__)
client = InfluxDBClient3(host=INFLUX_HOST, token=INFLUX_TOKEN, database=INFLUX_DB)
_hits = defaultdict(deque)


def authenticate():
    key = request.headers.get("X-API-Key", "")
    meta = API_KEYS.get(key)
    if not meta:
        return None, (jsonify(error="invalid or missing API key"), 401)
    # rate limit
    now = time.time(); q = _hits[key]
    while q and now - q[0] > WINDOW:
        q.popleft()
    if len(q) >= RATE_LIMIT:
        return None, (jsonify(error="rate limit exceeded"), 429)
    q.append(now)
    return meta, None


@app.get("/api/v1/history")
def history():
    meta, err = authenticate()
    if err:
        return err
    role = meta["role"]
    days = min(int(request.args.get("days", 1)), 30)
    if role == "public" and days > 1:
        return jsonify(error="public role limited to last 24h"), 403

    if role == "researcher":
        sql = f"""SELECT time, sensor_id, location, aqi, pm25, co2, alert_triggered
                  FROM air_quality
                  WHERE time >= now() - INTERVAL '{days} days'
                  ORDER BY time DESC LIMIT 5000"""
    else:
        sql = """SELECT date_bin(INTERVAL '1 hour', time) AS hour,
                        sensor_id, AVG(aqi) AS aqi_avg, AVG(pm25) AS pm25_avg
                 FROM air_quality
                 WHERE time >= now() - INTERVAL '1 day'
                 GROUP BY hour, sensor_id
                 ORDER BY hour DESC"""

    rows = client.query(query=sql, language="sql").to_pylist()
    for r in rows:
        for k, v in list(r.items()):
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()
    return jsonify({"role": role, "days": days, "count": len(rows), "results": rows})


@app.get("/health")
def health():
    return jsonify(status="ok")


if __name__ == "__main__":
    if not INFLUX_TOKEN:
        raise SystemExit("INFLUX_TOKEN env var required")
    print("API Gateway running on :5080", flush=True)
    print("  Keys: public-demo-key-123 (role=public, 24h aggregates)", flush=True)
    print("        research-demo-key-456 (role=researcher, up to 30d raw)", flush=True)
    print(f"  Rate limit: {RATE_LIMIT} req/min/key", flush=True)
    # Periodic self-probe so the terminal shows heartbeat activity.
    def _heartbeat():
        import time, urllib.request
        while True:
            time.sleep(30)
            try:
                with urllib.request.urlopen("http://localhost:5080/health", timeout=2) as r:
                    r.read()
            except Exception:
                pass
    import threading; threading.Thread(target=_heartbeat, daemon=True).start()
    app.run(host="0.0.0.0", port=5080)
