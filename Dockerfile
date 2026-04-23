FROM python:3.12-slim

WORKDIR /app

# System deps for confluent-kafka (librdkafka) and general build
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Each service is launched by overriding `command:` in docker-compose.yml
CMD ["python", "--version"]
