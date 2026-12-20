# kitchen_service.py - kuhinja: cita porudzbine i objavljuje statuse pripreme
import json
import time

from confluent_kafka import Consumer, Producer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "kitchen",
    "auto.offset.reset": "earliest",
})
producer = Producer({"bootstrap.servers": "localhost:9092"})


# Rebalans: kad instanca udje u grupu ili izadje, Kafka ponovo deli particije.
# on_assign je callback: Kafka ga pozove (unutar poll) sa novom listom particija.
def on_assign(consumer, partitions):
    # partitions = lista TopicPartition objekata; p.partition je broj particije
    print("Dodeljene particije:", [p.partition for p in partitions])


def send_status(order_id, status):
    event = {"order_id": order_id, "status": status}
    # kljuc = porudzbina: statusi jedne porudzbine ostaju u redosledu
    producer.produce("order-status", key=order_id, value=json.dumps(event))
    producer.poll(0)


consumer.subscribe(["orders"], on_assign=on_assign)  # prijavi callback za rebalans

print("Kuhinja radi... (Ctrl+C za kraj)")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Greska:", msg.error())
            continue

        order = json.loads(msg.value())
        print("Particija", msg.partition(), "- pripremam", order["order_id"],
              "za", order["restaurant_id"])

        send_status(order["order_id"], "PREPARING")
        time.sleep(3)  # simulacija pripreme jela
        send_status(order["order_id"], "READY")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    producer.flush()  # posalji statuse koji jos cekaju u baferu
