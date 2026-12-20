# analytics_service.py - vodi promet po restoranu
import json

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "analytics-v2",  # eksperiment C: nova grupa bez offseta cita celu istoriju
    "auto.offset.reset": "earliest",  # nova grupa cita od pocetka topica
})
consumer.subscribe(["orders"])

revenue = {}

print("Analytics servis ceka poruke... (Ctrl+C za kraj)")
try:
    while True:
        msg = consumer.poll(1.0)  # ceka do 1 s na novu poruku
        if msg is None:
            continue
        if msg.error():
            print("Greska:", msg.error())
            continue

        order = json.loads(msg.value())
        restaurant = order["restaurant_id"]
        revenue[restaurant] = revenue.get(restaurant, 0) + order["total"]
        print("Promet po restoranima:", revenue)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()  # javlja grupi da odlazi i cuva offset
