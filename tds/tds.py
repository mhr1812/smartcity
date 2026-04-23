"""TDS — Time-Series Store sink (ADR-04).

Independent consumer of `sensor.readings` that writes into InfluxDB 3. Tagged
by sensor_id, sensor_type, location. Breach events are written via the
`alert_triggered` field so historical queries can filter on them.
"""
import json, os
from confluent_kafka import Consumer
from influxdb_client_3 import InfluxDBClient3, Point, WritePrecision

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
INFLUX_HOST = os.getenv("INFLUX_HOST", "http://localhost:8181")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_DB = os.getenv("INFLUX_DB", "smartcity")
THRESHOLD = float(os.getenv("AQI_THRESHOLD", "150"))

if not INFLUX_TOKEN:
    raise SystemExit("INFLUX_TOKEN env var required")

client = InfluxDBClient3(host=INFLUX_HOST, token=INFLUX_TOKEN, database=INFLUX_DB)
consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "tds",
                     "auto.offset.reset": "latest"})
consumer.subscribe(["sensor.readings"])

print("TDS running; writing to InfluxDB", flush=True)
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        env = json.loads(msg.value())
        v = env["values"]
        aqi = float(v.get("aqi") or 0)
        p = (Point("air_quality")
             .tag("sensor_id", env["node_id"])
             .tag("sensor_type", env.get("sensor_type", "air_quality"))
             .tag("location", env.get("location") or "")
             .tag("source_protocol", env.get("source_protocol", "HTTP"))
             .field("aqi", aqi)
             .field("pm25", float(v.get("pm25") or 0))
             .field("co2", float(v.get("co2") or 0))
             .field("alert_triggered", 1 if aqi > THRESHOLD else 0)
             .time(env["timestamp"], WritePrecision.NS))
        client.write(record=p)
        print(f"TDS: wrote {env['node_id']} AQI={aqi:.0f} proto={env.get('source_protocol')} -> InfluxDB", flush=True)
finally:
    consumer.close()
