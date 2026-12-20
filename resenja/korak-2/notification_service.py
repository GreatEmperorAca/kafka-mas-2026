# notification_service.py - obavestava kupca o porudzbini
import json

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "notifications",
    "auto.offset.reset": "earliest",  # nova grupa cita od pocetka topica
})
consumer.subscribe(["orders"])

print("Notification servis ceka poruke... (Ctrl+C za kraj)")
try:
    while True:
        msg = consumer.poll(1.0)  # ceka do 1 s na novu poruku
        if msg is None:
            continue
        if msg.error():
            print("Greska:", msg.error())
            continue

        order = json.loads(msg.value())
        print("SMS za", order["customer"], "- porudzbina", order["order_id"], "je primljena")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()  # javlja grupi da odlazi i cuva offset
