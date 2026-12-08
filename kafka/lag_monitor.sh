#!/usr/bin/env bash
set -e

BOOTSTRAP="${1:-kafka:29092}"

echo "=== Kafka Consumer Groups & Lag ==="
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --all-groups \
  --describe
