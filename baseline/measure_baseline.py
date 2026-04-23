"""Concurrency benchmark for the BASELINE monolithic architecture.

Mirrors simulator/measure.py but posts to the baseline's /sensor-data
endpoint (port 5055) with the flat payload shape the baseline expects.

Usage:
    python baseline/measure_baseline.py 5
    python baseline/measure_baseline.py 10
    python baseline/measure_baseline.py 20
"""
import random, sys, threading, time
from datetime import datetime, timezone
import requests

URL = "http://localhost:5055/sensor-data"
DURATION = 60
INTERVAL = 5

latencies, success, errors = [], 0, 0
lock = threading.Lock()
stop = threading.Event()


def worker(sid):
    global success, errors
    while not stop.is_set():
        payload = {
            "sensor_id": f"BM-{sid:03d}",
            "location": "Bench",
            "aqi": random.randint(40, 120),
            "pm25": round(random.uniform(10, 60), 1),
            "co2": random.randint(380, 500),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        t0 = time.perf_counter()
        try:
            r = requests.post(URL, json=payload, timeout=10)
            dt = (time.perf_counter() - t0) * 1000
            if r.status_code == 201:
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
    print(f"[BASELINE] sensors={n} duration={elapsed:.1f}s success={success} errors={errors} "
          f"avg_ms={avg:.2f} p95_ms={p95:.2f} throughput_eps={tps:.2f}")


if __name__ == "__main__":
    main()
