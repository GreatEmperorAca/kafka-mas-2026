import json
import os
import sys
from datetime import UTC, datetime

# Omogucavamo import db.py iz glavnog direktorijuma projekta
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka import Consumer, Producer

from db import get_connection, save_parking_event

TOTAL_SPOTS = 100

BOOTSTRAP_SERVERS = "localhost:9092"
MAIN_TOPIC = "parking-events"
DLQ_TOPIC = "parking-events-dlq"


# Kafka Consumer
consumer = Consumer(
    {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "parking-monitor-v2",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
)


# Kafka Producer za Dead Letter Queue
dlq_producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})


# Povezivanje sa PostgreSQL bazom
db_conn = get_connection()


consumer.subscribe([MAIN_TOPIC])


# Ucitavanje trenutnog stanja iz baze
occupied_spots = {}

with db_conn.cursor() as cursor:
    cursor.execute("""
        SELECT spot_id, vehicle_id, floor
        FROM parking_spots
        WHERE is_occupied = TRUE
    """)

    for spot_id, vehicle_id, floor in cursor.fetchall():
        occupied_spots[spot_id] = {"vehicle_id": vehicle_id, "floor": str(floor)}

    cursor.execute("""
        SELECT
            COUNT(*) FILTER (
                WHERE event_type = 'PARKING_OCCUPIED'
            ),
            COUNT(*) FILTER (
                WHERE event_type IN ('PARKING_FREED', 'PARKING_VACATED')
            )
        FROM parking_events
    """)

    total_entries, total_exits = cursor.fetchone()


print("=============================================")
print("       SMARTGARAGE PARKING CONSUMER")
print("=============================================")
print("PostgreSQL konekcija uspesna!")
print(f"Ucitano zauzetih mesta: {len(occupied_spots)}")
print("Kafka consumer pokrenut!")
print("=============================================")


def display_statistics():

    occupied = len(occupied_spots)
    free = TOTAL_SPOTS - occupied
    occupancy = occupied / TOTAL_SPOTS * 100

    print("\n" + "=" * 45)
    print("          SMARTGARAGE - STATISTIKA")
    print("=" * 45)

    print(f"Ukupan kapacitet:       {TOTAL_SPOTS}")
    print(f"Zauzeta mesta:          {occupied}")
    print(f"Slobodna mesta:         {free}")
    print(f"Popunjenost garaze:     {occupancy:.1f}%")

    print("-" * 45)

    print(f"Ukupno ulazaka:         {total_entries}")
    print(f"Ukupno izlazaka:        {total_exits}")

    print("-" * 45)
    print("Zauzetost po spratovima:")

    for floor in ["-1", "-2", "-3"]:
        count = sum(1 for spot in occupied_spots.values() if spot["floor"] == floor)

        print(f"  Sprat {floor}: {count} zauzetih mesta")

    print("=" * 45)


def send_to_dlq(msg, reason):

    dlq_event = {
        "original_topic": msg.topic(),
        "original_partition": msg.partition(),
        "original_offset": msg.offset(),
        "failed_at": datetime.now(UTC).isoformat(),
        "error": str(reason),
        "original_message": msg.value().decode("utf-8", errors="replace"),
    }

    dlq_producer.produce(
        topic=DLQ_TOPIC,
        key=f"{msg.partition()}-{msg.offset()}",
        value=json.dumps(dlq_event).encode("utf-8"),
    )

    remaining = dlq_producer.flush(10)

    if remaining:
        raise RuntimeError("Slanje događaja u DLQ nije uspelo!")

    print("[DLQ] Dogadjaj uspesno poslat u parking-events-dlq")


def validate_event(event):

    if not isinstance(event, dict):
        raise ValueError("Dogadjaj mora biti JSON objekat")

    event_type = event.get("event_type")
    payload = event.get("payload")

    if event_type not in ("PARKING_OCCUPIED", "PARKING_FREED", "PARKING_VACATED"):
        raise ValueError(f"Nepoznat tip dogadjaja: {event_type}")

    if not isinstance(payload, dict):
        raise ValueError("Nedostaje ili nije validan payload")

    required_fields = [
        event.get("event_id"),
        event.get("timestamp"),
        event.get("business_id"),
        payload.get("vehicle_id"),
        payload.get("floor"),
    ]

    if any(value is None or value == "" for value in required_fields):
        raise ValueError("Nedostaju obavezna polja dogadjaja")

    return True


# Glavna Kafka petlja
try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print("[KAFKA ERROR]", msg.error())
            continue

        try:
            # Dekodiranje JSON dogadjaja
            event = json.loads(msg.value().decode("utf-8"))

            # Validacija
            validate_event(event)

            event_type = event["event_type"]
            payload = event["payload"]

            spot_id = event["business_id"]
            vehicle_id = payload["vehicle_id"]
            floor = str(payload["floor"])

            # Upis u PostgreSQL
            saved = save_parking_event(db_conn, event)

            if saved:
                if event_type == "PARKING_OCCUPIED":
                    occupied_spots[spot_id] = {"vehicle_id": vehicle_id, "floor": floor}

                    total_entries += 1

                    print(
                        f"\n[ULAZ] Vozilo {vehicle_id} "
                        f"zauzelo je mesto {spot_id} "
                        f"na spratu {floor}"
                    )

                elif event_type in ("PARKING_FREED", "PARKING_VACATED"):
                    occupied_spots.pop(spot_id, None)

                    total_exits += 1

                    print(
                        f"\n[IZLAZ] Vozilo {vehicle_id} oslobodilo je mesto {spot_id}"
                    )

                display_statistics()

                print("[DATABASE] Dogadjaj sacuvan.")

            else:
                print("[DATABASE] Dupliran dogadjaj - preskacem.")

            # Potvrda offseta nakon uspesne obrade
            consumer.commit(message=msg, asynchronous=False)

        except Exception as e:
            print("\n[ERROR]", e)

            try:
                # Slanje neispravnog dogadjaja u DLQ
                send_to_dlq(msg, e)

                # Potvrda tek nakon uspesnog slanja u DLQ
                consumer.commit(message=msg, asynchronous=False)

            except Exception as dlq_error:
                print("[DLQ ERROR]", dlq_error)

                raise RuntimeError("Dogadjaj nije obradjen niti sacuvan u DLQ.")


except KeyboardInterrupt:
    print("\nZaustavljanje consumer-a...")


finally:
    dlq_producer.flush()
    consumer.close()
    db_conn.close()

    print("SmartGarage consumer zaustavljen.")
