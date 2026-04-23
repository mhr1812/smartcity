#!/usr/bin/env bash
# First-time InfluxDB bootstrap. Run once after `docker-compose up -d influxdb`.
# Prints an `export INFLUX_TOKEN=...` line — copy it to your shell.
set -eu

echo "Waiting for InfluxDB to be healthy..."
for i in $(seq 1 30); do
  if curl -sf http://localhost:8181/health >/dev/null 2>&1; then break; fi
  sleep 1
done

echo "Creating admin token..."
TOKEN=$(docker-compose exec -T influxdb influxdb3 create token --admin \
        | grep -Eo 'apiv3_[A-Za-z0-9_-]+' | head -1)
if [ -z "$TOKEN" ]; then
  echo "ERROR: could not parse token from influxdb3 output"; exit 1
fi

echo "Creating database 'smartcity'..."
docker-compose exec -T influxdb influxdb3 create database smartcity --token "$TOKEN" || true

echo ""
echo "=== Setup complete ==="
echo "export INFLUX_TOKEN=$TOKEN"
echo ""
echo "Copy that export line into your shell, then run services:"
echo "  export INFLUX_TOKEN=$TOKEN"
echo "  python igw/igw.py   # in one terminal, etc."
