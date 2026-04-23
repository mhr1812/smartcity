"""Concurrency benchmark for Task 4 NFR quantification.

Measures end-to-end ingest latency and sustained throughput at the IGW HTTP
adapter. IGW → Kafka (async produce) → SPE/TDS/ANS/VDS as downstream
consumers. Response time reported here is the client-perceived time from
request start to IGW's 202 Accepted (i.e., enqueued onto Kafka).

Usage:
    python simulator/measure.py 5
    python simulator/measure.py 10
    python simulator/measure.py 20
"""
import random, sys, threading, time
from datetime import datetime, timezone
import requests

URL = "http://localhost:5060/ingest/http"
DURATION = 60
INTERVAL = 5

latencies = []
success = 0
errors = 0
lock = threading.Lock()
stop = threading.Event()


def worker(sid):
    global success, errors
    while not stop.is_set():
        payload = {
            "sensor_id": f"BM-{sid:03d}",
            "sensor_type": "air_quality",
            "location": "Bench",
            "value": random.randint(40, 120),
            "aqi": random.randint(40, 120),
            "pm25": round(random.uniform(10, 60), 1),
            "co2": random.randint(380, 500),
            "unit": "AQI",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        t0 = time.perf_counter()
        try:
            r = requests.post(URL, json=payload, timeout=5)
            dt = (time.perf_counter() - t0) * 1000
            if r.status_code in (200, 202, 201):
                with lock:
                    latencies.append(dt); success += 1
            else:
                with lock:
                    errors += 1
        except requests.RequestException:
            with lock:
                errors += 1
        time.sleep(INTERVAL)


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n)]
    t_start = time.perf_counter()
    for t in threads:
        t.start()
    time.sleep(DURATION)
    stop.set()
    elapsed = time.perf_counter() - t_start

    xs = sorted(latencies)
    avg = sum(xs) / len(xs) if xs else 0
    p95 = xs[int(len(xs) * 0.95) - 1] if xs else 0
    tps = success / elapsed if elapsed else 0
    print(f"sensors={n} duration={elapsed:.1f}s success={success} errors={errors} "
          f"avg_ms={avg:.2f} p95_ms={p95:.2f} throughput_eps={tps:.2f}")


if __name__ == "__main__":
    main()
