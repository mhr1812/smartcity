#!/usr/bin/env bash
# Launches all 7 Smart-City services in one terminal with tagged output.
# Prereqs: InfluxDB 3 on :8181, Kafka on :9092, INFLUX_TOKEN exported.
set -eu
if [ -z "${INFLUX_TOKEN:-}" ]; then echo "export INFLUX_TOKEN=... first"; exit 1; fi

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
source .venv/bin/activate

run() { ( "$@" 2>&1 | sed "s/^/[$1] /" ) & }

run python igw/igw.py
sleep 1
run python spe/spe.py
run python tds/tds.py
run python ans/ans.py
run python vds/vds.py
run python api_gateway/gw.py
sleep 1
run python simulator/simulator.py

wait
