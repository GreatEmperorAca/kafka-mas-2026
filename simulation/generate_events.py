# generate_events.py
# Simulacija rada SmartGarage sistema

import argparse
import random
import sys
import time
from pathlib import Path

# Dodavanje root direktorijuma projekta u Python import putanju
sys.path.append(str(Path(__file__).resolve().parent.parent))

from services.parking_producer import producer, publish_event

# Definisanje parking mesta po spratovima
PARKING_SPOTS = {
    -1: [f"A{i:03d}" for i in range(1, 41)],
    -2: [f"B{i:03d}" for i in range(1, 36)],
    -3: [f"C{i:03d}" for i in range(1, 26)],
}

VEHICLE_TYPES = ["car", "motorcycle", "van"]

# Registarske oznake za simulaciju
PLATE_PREFIXES = ["BG", "NS", "NI", "KG", "SU", "ZR"]


def generate_vehicle_id():
    """Generiše nasumičnu registarsku oznaku."""
    prefix = random.choice(PLATE_PREFIXES)
    number = random.randint(1000, 9999)
    suffix = random.choice(["AB", "CD", "EF", "GH", "JK"])

    return f"{prefix}-{number}-{suffix}"


def generate_parking_session(parking_spot, floor):
    """Simulira kompletan ciklus parkiranja jednog vozila."""

    vehicle_id = generate_vehicle_id()
    vehicle_type = random.choice(VEHICLE_TYPES)

    print(f"\n--- Nova parking sesija: {vehicle_id} ---")
    print(f"Sprat: {floor} | Parking mesto: {parking_spot}")

    # 1. Vozilo ulazi u garažu
    publish_event(
        event_type="VEHICLE_ENTERED",
        business_id=parking_spot,
        payload={
            "vehicle_id": vehicle_id,
            "floor": floor,
            "vehicle_type": vehicle_type,
        },
    )

    # 2. Vozilo zauzima parking mesto
    publish_event(
        event_type="PARKING_OCCUPIED",
        business_id=parking_spot,
        payload={
            "vehicle_id": vehicle_id,
            "floor": floor,
            "parking_spot_id": parking_spot,
            "vehicle_type": vehicle_type,
        },
    )

    # Simulacija vremena provedenog na parkingu
    parking_duration = random.randint(1, 5)
    time.sleep(parking_duration)

    # 3. Vozilo napušta garažu
    publish_event(
        event_type="VEHICLE_EXITED",
        business_id=parking_spot,
        payload={
            "vehicle_id": vehicle_id,
            "floor": floor,
            "parking_spot_id": parking_spot,
        },
    )

    # 4. Parking mesto se oslobađa
    publish_event(
        event_type="PARKING_FREED",
        business_id=parking_spot,
        payload={
            "vehicle_id": vehicle_id,
            "floor": floor,
            "parking_spot_id": parking_spot,
        },
    )

    # 5. Evidentiranje plaćanja
    payment_successful = random.random() < 0.9

    event_type = "PAYMENT_COMPLETED" if payment_successful else "PAYMENT_FAILED"

    parking_price = round(parking_duration * random.uniform(60, 100), 2)

    publish_event(
        event_type=event_type,
        business_id=parking_spot,
        payload={
            "vehicle_id": vehicle_id,
            "floor": floor,
            "parking_spot_id": parking_spot,
            "duration_minutes": parking_duration,
            "amount": parking_price,
            "currency": "RSD",
        },
    )

    print(f"Sesija završena: {vehicle_id}")


def main():
    parser = argparse.ArgumentParser(description="SmartGarage event simulator")

    parser.add_argument(
        "--sessions",
        type=int,
        default=10,
        help="Broj parking sesija koje treba simulirati",
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Pauza između parking sesija u sekundama",
    )

    args = parser.parse_args()

    if args.sessions < 1 or args.interval < 0:
        parser.error("Broj sesija mora biti pozitivan, a interval nenegativan.")

    # Sva parking mesta na raspolaganju
    available_spots = [
        (spot, floor) for floor, spots in PARKING_SPOTS.items() for spot in spots
    ]

    # Evidencija trenutno zauzetih mesta
    occupied_spots = {}

    random.shuffle(available_spots)

    print("=" * 45)
    print("       SMARTGARAGE EVENT SIMULATOR")
    print("=" * 45)
    print(f"Ukupan kapacitet garaže: {len(available_spots)}")
    print(f"Broj parking sesija: {args.sessions}")

    try:
        for i in range(args.sessions):
            if not available_spots:
                print("Nema slobodnih parking mesta!")
                break

            # Biramo isključivo slobodno parking mesto
            index = random.randrange(len(available_spots))
            parking_spot, floor = available_spots.pop(index)

            # Evidentiramo zauzeto mesto
            occupied_spots[parking_spot] = floor

            try:
                generate_parking_session(parking_spot, floor)

            finally:
                # Nakon završetka sesije mesto ponovo postaje slobodno
                occupied_spots.pop(parking_spot, None)
                available_spots.append((parking_spot, floor))

            print(f"\nZavršeno sesija: {i + 1}/{args.sessions}")
            print(f"Zauzeta mesta: {len(occupied_spots)}")
            print(f"Slobodna mesta: {len(available_spots)}")

            if i < args.sessions - 1:
                time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\nSimulacija prekinuta.")

    finally:
        print("\nČekamo slanje preostalih Kafka poruka...")
        producer.flush()
        print("Simulator završen!")


if __name__ == "__main__":
    main()
