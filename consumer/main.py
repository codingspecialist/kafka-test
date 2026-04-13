import json
import os
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


def make_consumer():
    while True:
        try:
            return KafkaConsumer(
                "demo",
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP"),
                group_id="demo-group",
                auto_offset_reset="earliest",
                value_deserializer=lambda v: json.loads(v.decode()),
            )
        except NoBrokersAvailable:
            print("Kafka not ready, retry in 3s...", flush=True)
            time.sleep(3)


consumer = make_consumer()
print("Consumer ready, waiting for messages...", flush=True)

for record in consumer:
    print(f"[{time.strftime('%H:%M:%S')}] received: {record.value}", flush=True)
    time.sleep(2)
    print(f"[{time.strftime('%H:%M:%S')}] done", flush=True)
