"""SPE — Stream Processing Engine (ADR-02).

Consumes canonical envelopes from `sensor.readings`, evaluates the AQI
threshold, and publishes breach events to `sensor.alerts`. Stateless; multiple
instances can run in parallel on different partitions.
"""
import json, os
from confluent_kafka import Consumer, Producer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
THRESHOLD = float(os.getenv("AQI_THRESHOLD", "150"))

consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "spe",
                     "auto.offset.reset": "latest"})
producer = Producer({"bootstrap.servers": KAFKA, "linger.ms": 5})
consumer.subscribe(["sensor.readings"])

print(f"SPE running; threshold AQI > {THRESHOLD}", flush=True)
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        env = json.loads(msg.value())
        aqi = env["values"].get("aqi")
        if aqi is None:
            continue
        if float(aqi) > THRESHOLD:
            breach = {**env, "breach": True, "threshold": THRESHOLD}
            producer.produce("sensor.alerts",
                             key=env["node_id"].encode(),
                             value=json.dumps(breach).encode())
            producer.poll(0)
            print(f"SPE: BREACH {env['node_id']} AQI={aqi} > {THRESHOLD} -> sensor.alerts", flush=True)
        else:
            print(f"SPE: ok    {env['node_id']} AQI={aqi}", flush=True)
finally:
    consumer.close()
