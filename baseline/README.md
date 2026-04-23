# Baseline — Monolithic Architecture

This is the **alternative architecture** referenced in the Task 4 comparison (§4.9.2 of the report). It is **not** the production prototype — that's the 7-service event-driven stack in the parent directory.

Why it's here: the rubric requires the architecture analysis to compare the implemented design against another pattern and quantify ≥2 NFRs for both. This baseline lets us run the same benchmark against a monolithic design and fill both columns of the comparison table with measured numbers.

## Shape

- **Single Flask process**, synchronous request flow:
  `ingest → validate → SQLite insert → threshold check → (console alert) → 201`
- **Port:** 5055 (to avoid collision with IGW on 5060 or VDS on 5070)
- **Persistence:** SQLite file at `baseline/readings.db`
- **No Kafka, no broker, no independent consumers** — everything happens inline in the HTTP handler

## Run

```bash
# Terminal 1 — start the baseline
python baseline/app.py

# Terminal 2 — benchmark at 5, 10, 20 concurrent sensors
python baseline/measure_baseline.py 5
python baseline/measure_baseline.py 10
python baseline/measure_baseline.py 20
```

Each benchmark run prints:
```
[BASELINE] sensors=N duration=60s success=X errors=Y avg_ms=A p95_ms=P throughput_eps=T
```

Copy `avg_ms`, `p95_ms`, `throughput_eps` into the "Monolith" column of the comparison table in the report.

## Stop

Ctrl+C in the terminal running `app.py`. The DB file persists at `baseline/readings.db`; delete it for a fresh run.

## Why no dashboard or alert service here

The benchmark only needs to measure the **ingest path** — latency and throughput at the POST endpoint. Adding a polling dashboard or email alerting would not change the measured numbers. The report's qualitative comparison (fault isolation, polling freshness, etc.) still stands; only the ingest-performance numbers need to be measured.
