import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

TOPIC = "raw-fleet-telematics"
BOOTSTRAP = "127.0.0.1:9092"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

for i in range(1, 6):
    vehicle_id = f"TRK-00{(i % 3) + 1}"
    payload = {
        "vehicle_id": vehicle_id,
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "lat": round(30.0444 + i * 0.001, 6),
        "lon": round(31.2357 + i * 0.001, 6),
        "speed_kmh": round(65.0 + i * 3, 1),
        "rpm": 1800 + i * 50,
        "fuel_flow_lph": 14.5,
        "ignition": "ON",
    }
    meta = producer.send(TOPIC, key=vehicle_id, value=payload).get(timeout=10)
    print(f"Sent to {meta.topic} [partition={meta.partition} offset={meta.offset}] key={vehicle_id}")
    time.sleep(0.3)

producer.flush()
producer.close()
