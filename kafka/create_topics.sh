#!/usr/bin/env bash
set -e

BOOTSTRAP="${1:-kafka:29092}"

echo "Creating Kafka topics on $BOOTSTRAP..."

for TOPIC in raw-fleet-telematics clean-fleet-telematics dlq-fleet-telematics fleet-alerts; do
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$TOPIC" \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=86400000
done

echo "Current topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
