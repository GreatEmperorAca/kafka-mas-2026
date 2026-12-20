#!/usr/bin/env sh
# Korak 0: kreira topice orders i order-status (po 3 particije)
# Pokretanje iz korena projekta: sh scripts/create_topics.sh
for topic in orders order-status; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 \
    --create --if-not-exists --topic "$topic" --partitions 3
done
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 --describe --topic orders
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 --describe --topic order-status
