import json
import os
import time

from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

app = FastAPI()


def make_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP"),
                value_serializer=lambda v: json.dumps(v).encode(),
            )
        except NoBrokersAvailable:
            print("Kafka not ready, retry in 3s...", flush=True)
            time.sleep(3)


producer = make_producer()


class Msg(BaseModel):
    message: str


@app.post("/publish")
def publish(msg: Msg):
    producer.send("demo", {"message": msg.message, "ts": time.time()})
    return {"status": "queued", "message": msg.message}


@app.get("/health")
def health():
    return {"ok": True}
