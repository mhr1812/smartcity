# Smart City IoT — Prototype

End-to-end prototype of the **Real-Time Air Quality Monitoring and Alert System** feature from the Smart City platform architecture (Task 4).

Seven independent processes communicating over Apache Kafka, with a OneM2M-style IoT Gateway (two protocol adapters), a time-series database (InfluxDB 3), independent alerting, an SSE dashboard, and a role-gated third-party API.

```
simulator ──► IGW ──► Kafka (sensor.readings) ──┬──► SPE ──► Kafka (sensor.alerts) ──► ANS
                                                ├──► TDS ──► InfluxDB ◄── API Gateway
                                                └──► VDS ──► Browser (SSE)
```

## Structure
```
smart-city-iot/
├── simulator/
│   ├── simulator.py     # 5 sensors (HTTP + MQTT-style + edge-batched)
│   └── measure.py       # NFR benchmark driver
├── igw/igw.py           # IoT Gateway: 2 protocol adapters → Kafka
├── spe/spe.py           # Stream Processing Engine (threshold)
├── tds/tds.py           # Time-Series sink → InfluxDB 3
├── ans/ans.py           # Alert & Notification Service
├── vds/vds.py           # Dashboard service (SSE push)
├── api_gateway/gw.py    # External API (auth + RBAC + 30-day bound)
├── dashboard/index.html # SSE dashboard
├── requirements.txt
├── run_all.sh           # Launches all 7 project services (macOS/Linux)
└── README.md
```

## Ports

| Service    | Port                       |
|------------|----------------------------|
| InfluxDB 3 | 8181                       |
| Kafka      | 9092 (broker), 9093 (controller) |
| IGW        | 5060 (HTTP), 1883 (MQTT-style TCP) |
| VDS        | 5070                       |
| API GW     | 5080                       |

---

## macOS setup

### 1. Install infra (one-time)
```bash
brew install influxdb influxdb-cli kafka python@3.12
```

### 2. Install Python dependencies
```bash
cd smart-city-iot
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start InfluxDB — terminal A, leave running
```bash
influxdb3 serve \
  --node-id smartcity \
  --object-store file \
  --data-dir /opt/homebrew/var/lib/influxdb
```

### 4. Start Kafka (KRaft mode) — terminal B, leave running
```bash
kafka-server-start /opt/homebrew/etc/kafka/server.properties
```

### 5. First-time InfluxDB + Kafka bootstrap — terminal C
```bash
# Create admin token — COPY the printed token
influxdb3 create token --admin

export INFLUX_TOKEN=<paste-token>

# Create database (first run only)
influxdb3 create database smartcity --token "$INFLUX_TOKEN"

# Create Kafka topics (first run only)
kafka-topics --bootstrap-server localhost:9092 --create --topic sensor.readings --partitions 3 --replication-factor 1
kafka-topics --bootstrap-server localhost:9092 --create --topic sensor.alerts   --partitions 1 --replication-factor 1
```

### 6. Run all 7 services — terminal C
```bash
export INFLUX_TOKEN=<paste-same-token>
./run_all.sh
```

### 7. Open the dashboard
```
http://localhost:5070/
```

---

## Windows setup

Windows has no native `brew`; use WSL2 **or** run Kafka/InfluxDB on Windows directly. WSL2 is the easier and recommended path.

### Option A — WSL2 (recommended, mirrors macOS)

1. Install WSL2 with Ubuntu from the Microsoft Store, or run in PowerShell as admin:
   ```powershell
   wsl --install -d Ubuntu
   ```
2. Reboot, launch Ubuntu, then inside WSL follow the **Linux commands** below (same as macOS but using `apt` / downloaded tarballs).

Inside Ubuntu:
```bash
sudo apt update && sudo apt install -y openjdk-17-jre-headless python3.12 python3.12-venv git curl

# InfluxDB 3 Core
curl -LO https://download.influxdata.com/influxdb3/core/linux_amd64/3.9.1/influxdb3-core-3.9.1.tar.gz
tar xzf influxdb3-core-3.9.1.tar.gz
sudo mv influxdb3 /usr/local/bin/

# Kafka
curl -LO https://downloads.apache.org/kafka/4.2.0/kafka_2.13-4.2.0.tgz
tar xzf kafka_2.13-4.2.0.tgz
sudo mv kafka_2.13-4.2.0 /opt/kafka
echo 'export PATH=$PATH:/opt/kafka/bin' >> ~/.bashrc && source ~/.bashrc

# Clone the project and install Python deps
cd smart-city-iot
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Then start InfluxDB, Kafka, and services in three separate WSL terminals exactly as in the **macOS steps 3–7 above**, using these Linux paths instead:
- InfluxDB data dir: `--data-dir /var/lib/influxdb`
- Kafka config: `/opt/kafka/config/server.properties`

Open `http://localhost:5070/` in your **Windows** browser — WSL2 forwards it automatically.

### Option B — Native Windows (PowerShell)

1. Install Java, Python, and Git:
   ```powershell
   winget install --id EclipseAdoptium.Temurin.17.JRE -e
   winget install --id Python.Python.3.12 -e
   winget install --id Git.Git -e
   ```
2. Download Kafka and extract to `C:\kafka`:
   https://downloads.apache.org/kafka/4.2.0/kafka_2.13-4.2.0.tgz
3. Download InfluxDB 3 Core for Windows and extract to `C:\influxdb3`:
   https://docs.influxdata.com/influxdb3/core/install/
4. Python deps (PowerShell, in the project folder):
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
5. Start InfluxDB (PowerShell #1):
   ```powershell
   C:\influxdb3\influxdb3.exe serve --node-id smartcity --object-store file --data-dir C:\influxdb3\data
   ```
6. Start Kafka in KRaft mode (PowerShell #2):
   ```powershell
   C:\kafka\bin\windows\kafka-server-start.bat C:\kafka\config\server.properties
   ```
7. First-time bootstrap (PowerShell #3):
   ```powershell
   C:\influxdb3\influxdb3.exe create token --admin
   $env:INFLUX_TOKEN = "<paste-token>"
   C:\influxdb3\influxdb3.exe create database smartcity --token $env:INFLUX_TOKEN
   C:\kafka\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic sensor.readings --partitions 3 --replication-factor 1
   C:\kafka\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic sensor.alerts --partitions 1 --replication-factor 1
   ```
8. Run the 7 services. `run_all.sh` is bash-only, so on native Windows run each service in its own PowerShell window:
   ```powershell
   # In each PowerShell window: activate venv and set token first
   .\.venv\Scripts\Activate.ps1
   $env:INFLUX_TOKEN = "<paste-token>"

   # Then one service per window (in this order):
   python igw\igw.py
   python spe\spe.py
   python tds\tds.py
   python ans\ans.py
   python vds\vds.py
   python api_gateway\gw.py
   python simulator\simulator.py
   ```
9. Open `http://localhost:5070/` in your browser.

---

## What to watch during the demo

- **Dashboard** at `http://localhost:5070/` — 5 live rows, sparklines, alert-history table. AQ-003 flashes red when its edge-batched burst contains a breach (every ~3 minutes).
- **IGW logs** — `POST /ingest/http → 202` alternating with MQTT burst lines.
- **SPE logs** — `SPE: ok ...` for every reading; `SPE: BREACH ... -> sensor.alerts` on threshold.
- **ANS logs** — `ALERT: Sensor AQ-003 crossed threshold. AQI = N` + `SMS-fallback: ...`.
- **TDS logs** — `TDS: wrote AQ-00X AQI=N proto=HTTP|MQTT -> InfluxDB`.

## Third-party API examples

```bash
# no key → 401
curl -i http://localhost:5080/api/v1/history

# public role → last 24h aggregates (role returns hourly averages)
curl -H "X-API-Key: public-demo-key-123" http://localhost:5080/api/v1/history

# researcher role → up to 30 days raw
curl -H "X-API-Key: research-demo-key-456" "http://localhost:5080/api/v1/history?days=7"

# public asking for >1 day → 403
curl -i -H "X-API-Key: public-demo-key-123" "http://localhost:5080/api/v1/history?days=30"
```

## Email alerts (optional)

Set before launching ANS (or `run_all.sh`):
```bash
export SMTP_USER=you@gmail.com
export SMTP_PASS=<16-char-gmail-app-password>   # not your login password
export ALERT_TO=recipient@example.com
```
Gmail requires 2FA enabled and an **App Password** created at https://myaccount.google.com/apppasswords.

## NFR benchmark (Task 4 quantification)

With the full stack running:
```bash
python simulator/measure.py 5
python simulator/measure.py 10
python simulator/measure.py 20
```
Each run prints `avg_ms`, `p95_ms`, and `throughput_eps` over 60 seconds — drop these into the report table.

## Stop everything

**macOS / Linux / WSL2:**
```bash
pkill -f "igw/igw.py|spe/spe.py|tds/tds.py|ans/ans.py|vds/vds.py|api_gateway/gw.py|simulator/simulator.py"
# Ctrl+C the Kafka and InfluxDB terminals
```

**Windows native:** close each PowerShell window (Ctrl+C then Enter).

## Data model (InfluxDB)

Measurement: `air_quality`
- **Tags:** `sensor_id`, `sensor_type`, `location`, `source_protocol`
- **Fields:** `aqi`, `pm25`, `co2`, `alert_triggered`
- **Time:** client-supplied ISO-8601 UTC

Inspect directly:
```bash
influxdb3 query --database smartcity --token "$INFLUX_TOKEN" \
  "SELECT sensor_id, aqi, alert_triggered, time FROM air_quality ORDER BY time DESC LIMIT 10"
```

## Kafka topics

| Topic             | Partitions | Producers | Consumer groups |
|-------------------|-----------:|-----------|-----------------|
| `sensor.readings` | 3          | IGW       | `spe`, `tds`, `vds-<pid>` |
| `sensor.alerts`   | 1          | SPE       | `ans`           |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Connection refused on :8181` | InfluxDB not running — start it first |
| `Broker not available` / `NoBrokersAvailable` | Kafka not ready yet — wait ~5 s after `kafka-server-start` |
| `Address already in use` on 5060/5070/5080 | Old service still running — `pkill -f ...` or close the terminal |
| `INFLUX_TOKEN env var required` | Token not exported in the shell that launched the service |
| `ConnectionRefusedError` in TDS | InfluxDB died; TDS will error until it's restarted. Restart both InfluxDB and TDS |
| `email send failed: nodename nor servname provided` | DNS unreachable or blocked — email optional; ignore if alerts are only needed via console/SMS-fallback |
| Dashboard stays blank | Browser blocked SSE — open DevTools Console; check `GET /stream` returns 200 |

---

## Docker setup (alternative to native install)

You can run Kafka + InfluxDB as Docker containers and either (a) run all 7 app services inside Docker too, or (b) keep Kafka/InfluxDB in Docker and run the 7 services natively against them.

### Install Docker

**macOS:**

- **Docker Desktop** (GUI, easiest): https://www.docker.com/products/docker-desktop/ — drag to Applications, launch, wait for whale icon in menu bar. Includes `docker compose` as a subcommand.
- **Colima** (CLI only, lighter): `brew install colima docker docker-compose && colima start`. If `docker compose` (with space) isn't recognised, use the hyphenated form `docker-compose` everywhere, or link the plugin: `mkdir -p ~/.docker/cli-plugins && ln -sfn "$(brew --prefix)/bin/docker-compose" ~/.docker/cli-plugins/docker-compose`.

**Windows:**

- **Docker Desktop**: https://www.docker.com/products/docker-desktop/ — installer handles everything including the WSL2 backend.

Verify:
```bash
docker --version
docker-compose --version   # or: docker compose version
```

### Option A — Everything in Docker (all 9 containers)

From the project root:

```bash
# 1. Start only infra first (app services need a token that doesn't exist yet)
docker-compose up -d --build kafka kafka-init influxdb

# 2. Bootstrap InfluxDB — creates admin token + 'smartcity' database
./docker_bootstrap.sh           # macOS / Linux / WSL2
# Copy the printed export line

# 3. Export the token, then bring up the 7 app services
export INFLUX_TOKEN=<paste-from-step-2>
docker-compose up -d --build
```

**Windows PowerShell** (step 2 & 3 different):

```powershell
# Bootstrap (equivalent of docker_bootstrap.sh)
docker-compose exec -T influxdb influxdb3 create token --admin
# Copy the apiv3_... token from the output

$env:INFLUX_TOKEN = "<paste-token>"
docker-compose exec -T influxdb influxdb3 create database smartcity --token $env:INFLUX_TOKEN

docker-compose up -d --build
```

Dashboard: `http://localhost:5070/`
API Gateway: `http://localhost:5080/api/v1/history`

**Subsequent runs** (token persists in the `influxdb-data` volume):

```bash
export INFLUX_TOKEN=<same-token-as-before>
docker-compose up -d
```

### Option B — Only Kafka + InfluxDB in Docker, 7 services native

Useful if you want to watch logs in separate terminals or iterate on code without rebuilding images.

```bash
# 1. Start just Kafka + InfluxDB in Docker
docker-compose up -d --build kafka kafka-init influxdb

# 2. Bootstrap (prints the token export line)
./docker_bootstrap.sh

# 3. In each new terminal, export these before running a service
export INFLUX_TOKEN=<from-bootstrap>
export KAFKA_BOOTSTRAP=localhost:9092
export INFLUX_HOST=http://localhost:8181

# 4. Run each of the 7 services in its own terminal (or use run_all.sh)
python igw/igw.py       # terminal 1
python spe/spe.py       # terminal 2
python tds/tds.py       # terminal 3
python ans/ans.py       # terminal 4
python vds/vds.py       # terminal 5
python api_gateway/gw.py # terminal 6
python simulator/simulator.py # terminal 7 — start last
```

Tip: save the three exports to a `.envrc` file, then `source .envrc` in each new terminal.

### Docker commands cheat sheet

```bash
docker-compose ps              # show status of all containers
docker-compose logs -f ans     # tail ANS logs
docker-compose logs -f tds     # tail TDS logs
docker-compose down            # stop everything (data persists in volume)
docker-compose down -v         # stop + wipe InfluxDB data (forces fresh token)
docker-compose restart spe     # restart one service
```

### Docker-specific troubleshooting

| Symptom | Fix |
|---|---|
| `docker: unknown command: docker compose` | Use hyphen form: `docker-compose ...`. Or link plugin: `mkdir -p ~/.docker/cli-plugins && ln -sfn "$(brew --prefix)/bin/docker-compose" ~/.docker/cli-plugins/docker-compose` |
| `failed to resolve reference "bitnami/kafka:3.9"` | Bitnami pulled the tag. Image in compose is now `apache/kafka:3.9.0` — pull again |
| `Failed to bind address` in InfluxDB logs | Port 8181 already in use by a native `influxdb3` process — `pkill -f "influxdb3 serve"` |
| `WARN[0000] The "INFLUX_TOKEN" variable is not set` | Only matters for app services (tds, gw). Safe to ignore when launching kafka/influxdb/kafka-init |
| `ERROR: could not parse token from influxdb3 output` in bootstrap | You used `docker compose` form in the script; use `docker-compose` (hyphen) — script is already updated |
| Containers exit immediately | `docker-compose logs <service>` — usually a missing env var or stale `INFLUX_TOKEN` |
| Token lost after `down -v` | Expected: `-v` wipes the volume. Re-run `./docker_bootstrap.sh` to generate a fresh one |
