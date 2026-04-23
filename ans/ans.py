"""ANS — Alert and Notification Service (FR-04, FR-12).

Independently deployable consumer of `sensor.alerts`. A failure in VDS or TDS
does not affect alert delivery; that is the ASR-4 guarantee. SMS fallback is
simulated by a separate log line (the production service would call an SMS
provider here; no smartphone dependency).
"""
import json, os, smtplib, threading
from email.message import EmailMessage
from confluent_kafka import Consumer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
SMTP_TIMEOUT = int(os.getenv("SMTP_TIMEOUT", "5"))

consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "ans",
                     "auto.offset.reset": "latest"})
consumer.subscribe(["sensor.alerts"])


def _send_email_sync(subject, body, user, pwd, to):
    msg = EmailMessage()
    msg["Subject"] = subject; msg["From"] = user; msg["To"] = to
    msg.set_content(body)
    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=SMTP_TIMEOUT) as s:
            s.login(user, pwd); s.send_message(msg)
        print(f"ANS: email delivered to {to}", flush=True)
    except Exception as ex:
        print(f"ANS: email send failed: {ex}", flush=True)


def notify_email(subject, body):
    user, pwd, to = os.getenv("SMTP_USER"), os.getenv("SMTP_PASS"), os.getenv("ALERT_TO")
    if not (user and pwd and to):
        return
    # Fire-and-forget: a slow/failing SMTP must not block Kafka consumption.
    threading.Thread(target=_send_email_sync,
                     args=(subject, body, user, pwd, to),
                     daemon=True).start()


print("ANS running; listening for breaches", flush=True)
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        e = json.loads(msg.value())
        aqi = e["values"]["aqi"]
        sid = e["node_id"]
        print(f"ALERT: Sensor {sid} crossed threshold. AQI = {aqi}", flush=True)
        print(f"SMS-fallback: [{sid}] AQI={aqi} — alert dispatched to no-smartphone users", flush=True)
        notify_email(f"Air Quality Alert: {sid}",
                     f"Sensor {sid} reported AQI={aqi} (threshold {e.get('threshold')}).")
finally:
    consumer.close()
