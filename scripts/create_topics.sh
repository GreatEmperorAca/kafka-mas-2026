
#!/usr/bin/env bash

CONTAINER="kafka"
BROKER="localhost:9092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

echo "Creating SmartGarage topics..."

docker exec "$CONTAINER" "$KAFKA_TOPICS" \
  --bootstrap-server "$BROKER" \
  --create --if-not-exists \
  --topic parking-events \
  --partitions 3 \
  --replication-factor 1

docker exec "$CONTAINER" "$KAFKA_TOPICS" \
  --bootstrap-server "$BROKER" \
  --create --if-not-exists \
  --topic parking-dlq \
  --partitions 1 \
  --replication-factor 1

echo ""
echo "Verifying topics..."

docker exec "$CONTAINER" "$KAFKA_TOPICS" \
  --bootstrap-server "$BROKER" --list

echo ""
echo "SmartGarage topics setup completed!"
