import json

from confluent_kafka import Consumer

TOTAL_SPOTS = 100

consumer = Consumer(
    {
        "bootstrap.servers": "localhost:9092",
        "group.id": "parking-monitor-v2",
        "auto.offset.reset": "earliest",
    }
)

consumer.subscribe(["parking-events"])

# Evidencija trenutno zauzetih mesta
# Ključ je ID parking mesta, a vrednost podaci o vozilu.
occupied_spots = {}

# Ukupan broj uspešnih ulazaka i izlazaka
total_entries = 0
total_exits = 0


def display_statistics():
    occupied = len(occupied_spots)
    free = TOTAL_SPOTS - occupied
    occupancy = (occupied / TOTAL_SPOTS) * 100

    print("\n" + "=" * 45)
    print("          SMARTGARAGE - STATISTIKA")
    print("=" * 45)

    print(f"Ukupan kapacitet:       {TOTAL_SPOTS}")
    print(f"Zauzeta mesta:          {occupied}")
    print(f"Slobodna mesta:         {free}")
    print(f"Popunjenost garaže:     {occupancy:.1f}%")

    print("-" * 45)
    print(f"Ukupno ulazaka:         {total_entries}")
    print(f"Ukupno izlazaka:        {total_exits}")

    print("-" * 45)
    print("Zauzetost po spratovima:")

    for floor in ["-1", "-2", "-3"]:
        count = sum(1 for spot in occupied_spots.values() if spot["floor"] == floor)
        print(f"  Sprat {floor}: {count} zauzetih mesta")

    print("=" * 45)


print("Parking consumer čeka događaje... (Ctrl+C za kraj)")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print("Greška:", msg.error())
            continue

        event = json.loads(msg.value().decode("utf-8"))

        event_type = event.get("event_type")
        payload = event.get("payload", {})
        spot_id = event.get("business_id")
        vehicle_id = payload.get("vehicle_id")
        floor = str(payload.get("floor"))

        if event_type == "PARKING_OCCUPIED":
            if spot_id in occupied_spots:
                print(f"[UPOZORENJE] Mesto {spot_id} je već zauzeto!")
                continue

            occupied_spots[spot_id] = {"vehicle_id": vehicle_id, "floor": floor}

            total_entries += 1

            print(
                f"\n[ULAZ] Vozilo {vehicle_id} "
                f"zauzelo je mesto {spot_id} "
                f"na spratu {floor}"
            )

        elif event_type == "PARKING_VACATED":
            if spot_id not in occupied_spots:
                print(f"[UPOZORENJE] Mesto {spot_id} nije evidentirano kao zauzeto!")
                continue

            del occupied_spots[spot_id]
            total_exits += 1

            print(f"\n[IZLAZ] Vozilo {vehicle_id} oslobodilo je mesto {spot_id}")

        else:
            print("[NEPOZNAT DOGAĐAJ]", event)
            continue

        display_statistics()

except KeyboardInterrupt:
    print("\nZaustavljanje consumer-a...")

finally:
    consumer.close()
