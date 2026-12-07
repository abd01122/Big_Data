import json
import sys
from kafka import KafkaConsumer

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "raw-fleet-telematics"
BOOTSTRAP = "127.0.0.1:9092"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id="kafka-test-consumer",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)

print(f"Listening on topic '{TOPIC}' ({BOOTSTRAP})... Press Ctrl+C to stop.")
try:
    for msg in consumer:
        print(
            f"[partition={msg.partition} offset={msg.offset} key={msg.key}] "
            f"{json.dumps(msg.value)}"
        )
except KeyboardInterrupt:
    print("\nStopped.")
finally:
    consumer.close()
