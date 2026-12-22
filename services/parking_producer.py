# parking_producer.py
# Producer aplikacija za SmartGarage sistem

import json
import os
import uuid
from datetime import UTC, datetime

from confluent_kafka import Producer

# Kafka konfiguracija
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_PARKING_TOPIC", "parking-events")

producer = Producer({"bootstrap.servers": KAFKA_BROKER})


# Dozvoljeni tipovi događaja
EVENT_TYPES = [
    "VEHICLE_ENTERED",
    "PARKING_OCCUPIED",
    "VEHICLE_EXITED",
    "PARKING_FREED",
    "PAYMENT_COMPLETED",
    "PAYMENT_FAILED",
]


# Callback funkcija za potvrdu slanja poruke
def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Greska pri slanju poruke: {err}")
    else:
        print(
            f"[SENT] Topic: {msg.topic()} | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()} | "
            f"Key: {msg.key().decode('utf-8')}"
        )


# Funkcija za kreiranje i slanje događaja
def publish_event(event_type, business_id, payload):

    if event_type not in EVENT_TYPES:
        raise ValueError(f"Nepoznat tip događaja: {event_type}")

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": datetime.now(UTC).isoformat(),
        "business_id": business_id,
        "payload": payload,
    }

    producer.produce(
        topic=KAFKA_TOPIC,
        key=business_id,
        value=json.dumps(event, ensure_ascii=False),
        callback=delivery_report,
    )

    producer.poll(0)

    print(f"[PRODUCER] Kreiran događaj: {event_type} | Business ID: {business_id}")

    return event
