#!/usr/bin/env bash
set -euo pipefail
KAFKA_CLI=/opt/kafka/bin/kafka-topics.sh
for topic in vacancies answers; do
  sudo docker exec itmo-kafka "$KAFKA_CLI" --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1 \
    --config retention.ms=604800000
 done
