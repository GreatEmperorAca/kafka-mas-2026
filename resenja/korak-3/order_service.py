# order_service.py - prima porudzbine preko REST API-ja i objavljuje ih u Kafku
import json
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="Zalogaj - order service")
producer = Producer({"bootstrap.servers": "localhost:9092"})


# Order opisuje JSON koji klijent salje na POST /orders.
# BaseModel (Pydantic) proverava tipove: ako polje fali ili je pogresnog tipa,
# FastAPI sam vraca gresku 422 i nasa funkcija se uopste ne poziva.
class Order(BaseModel):
    restaurant_id: str
    customer: str
    items: list[str]
    total: float


# callback: funkcija koju ne zovemo mi, nego je Kafka klijent pozove kasnije
def delivery_report(err, msg):
    # Kafka poziva ovu funkciju kada broker potvrdi (ili odbije) upis poruke
    if err is not None:
        print("Greska pri slanju:", err)
    else:
        print("Upisano: particija", msg.partition(), "offset", msg.offset())


@app.post("/orders")
def create_order(order: Order):
    event = order.model_dump()  # Pydantic objekat -> obican dict
    # uuid4().hex je 32 heksa znaka; [:8] uzima prvih 8 (kratak, citljiv ID)
    event["order_id"] = uuid.uuid4().hex[:8]
    event["created_at"] = datetime.now(timezone.utc).isoformat()

    # kljuc = restoran: sve porudzbine jednog restorana idu u istu particiju
    producer.produce(  # samo stavlja poruku u bafer; slanje ide u pozadini
        topic="orders",
        key=order.restaurant_id,
        value=json.dumps(event),  # dict -> JSON string (Kafka prenosi bajtove)
        callback=delivery_report,
    )
    # poll(0): ne ceka (0 s), samo pozove callback za potvrde koje su vec stigle
    producer.poll(0)

    return {"status": "primljeno", "order_id": event["order_id"]}
