"""Producer streaming: mengirim event suhu ke Kafka (topik temperature.raw) berkunci device_id.
Memakai dataset golden (di-loop dengan event_id baru) + opsi menyuntik data kotor (INJECT_BAD=1)."""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

DEVICES = {"D1": 26.0, "D2": 28.0, "D3": 22.5}
P = KafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                  value_serializer=lambda v: json.dumps(v).encode(), key_serializer=str.encode)
RATE = float(os.getenv("EVENTS_PER_SEC", "2"))
BAD = os.getenv("INJECT_BAD", "1") == "1"


def event(dev, temp, eid=None):
    return {"event_id": eid or str(uuid.uuid4()), "device_id": dev,
            "recorded_at": datetime.now(timezone.utc).isoformat(), "temperature_c": temp}


while True:
    dev = random.choice(list(DEVICES))
    ev = event(dev, round(DEVICES[dev] + random.uniform(-1.5, 1.5), 2))
    P.send("temperature.raw", key=dev, value=ev)
    if BAD and random.random() < 0.25:
        kind = random.choice(["dup", "temp", "unknown", "ts", "missing"])
        bad = dict(ev)
        if kind == "dup": pass
        elif kind == "temp": bad.update(event_id=str(uuid.uuid4()), temperature_c=99.9)
        elif kind == "unknown": bad.update(event_id=str(uuid.uuid4()), device_id="D9")
        elif kind == "ts": bad.update(event_id=str(uuid.uuid4()), recorded_at="bukan-waktu")
        else: bad.pop("device_id")
        P.send("temperature.raw", key=dev, value=bad)
    P.flush()
    time.sleep(1.0 / RATE)
