from datetime import UTC, datetime

import psycopg2

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "database": "smartgarage",
    "user": "smartgarage",
    "password": "smartgarage123",
}


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def save_parking_event(conn, event):
    event_id = event.get("event_id")
    event_type = event.get("event_type")
    spot_id = event.get("business_id")
    payload = event.get("payload", {})

    vehicle_id = payload.get("vehicle_id")
    floor = str(payload.get("floor"))

    timestamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))

    # Čuvamo vreme u UTC formatu
    timestamp = timestamp.astimezone(UTC).replace(tzinfo=None)

    try:
        with conn.cursor() as cursor:
            # Upis događaja (sprečavamo duplikate)
            cursor.execute(
                """
                INSERT INTO parking_events (
                    event_id,
                    event_type,
                    spot_id,
                    vehicle_id,
                    floor,
                    event_timestamp
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING id
            """,
                (event_id, event_type, spot_id, vehicle_id, floor, timestamp),
            )

            # Ako je događaj već obrađen, ne menjamo stanje
            if cursor.fetchone() is None:
                conn.commit()
                return False

            if event_type == "PARKING_OCCUPIED":
                cursor.execute(
                    """
                    UPDATE parking_spots
                    SET is_occupied = TRUE,
                        vehicle_id = %s,
                        last_updated = CURRENT_TIMESTAMP
                    WHERE spot_id = %s
                """,
                    (vehicle_id, spot_id),
                )

            elif event_type in ("PARKING_VACATED", "PARKING_FREED"):
                cursor.execute(
                    """
                    UPDATE parking_spots
                    SET is_occupied = FALSE,
                        vehicle_id = NULL,
                        last_updated = CURRENT_TIMESTAMP
                    WHERE spot_id = %s
                """,
                    (spot_id,),
                )

            else:
                conn.rollback()
                return False

            if cursor.rowcount == 0:
                raise ValueError(f"Nepoznato parking mesto: {spot_id}")

        conn.commit()
        return True

    except Exception:
        conn.rollback()
        raise
