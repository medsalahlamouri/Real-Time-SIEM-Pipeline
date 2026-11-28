#!/bin/sh
# =====================================================================
#  Kafka topic creation (executed by the kafka-init job)
#  - 3 partitions       : Spark reads the stream with 3 parallel tasks
#  - replication = 1    : single broker in the cluster
#  - retention = 7 days
# =====================================================================
set -e

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
TOPIC="${KAFKA_TOPIC:-security-logs}"
PARTITIONS="${KAFKA_PARTITIONS:-3}"
KAFKA_BIN=/opt/kafka/bin

echo "[kafka-init] Creating topic ${TOPIC} (${PARTITIONS} partitions) on ${BOOTSTRAP}"

"${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" \
  --create --if-not-exists \
  --topic "${TOPIC}" \
  --partitions "${PARTITIONS}" \
  --replication-factor 1 \
  --config retention.ms=604800000

echo "[kafka-init] Topic description:"
"${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --topic "${TOPIC}"

echo "[kafka-init] Done."
