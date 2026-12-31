#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${1:-localhost:9092}"
CONTAINER_NAME="${KAFKA_CONTAINER:-siem-kafka}"

echo "Creating SIEM Kafka topics via ${CONTAINER_NAME} (${BOOTSTRAP_SERVER})..."

docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic auth-logs --partitions 3 --replication-factor 1

docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic security-alerts --partitions 3 --replication-factor 1

docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic security-metrics --partitions 1 --replication-factor 1

docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic invalid-logs --partitions 1 --replication-factor 1

docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic security-prealerts --partitions 3 --replication-factor 1

echo "--- Topics list ---"
docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --list

echo "--- Topics describe ---"
docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --describe
