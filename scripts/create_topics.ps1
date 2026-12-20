# Korak 0: kreira topice orders i order-status (po 3 particije)
# Pokretanje iz korena projekta: .\scripts\create_topics.ps1
foreach ($topic in @("orders", "order-status")) {
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 `
        --create --if-not-exists --topic $topic --partitions 3
}
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 --describe --topic orders
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 --describe --topic order-status
