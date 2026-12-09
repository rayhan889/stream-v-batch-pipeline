#!/usr/bin/env bash
set -euo pipefail
set -a
source "$(dirname "$0")/../.env"
set +a
: "${KAFKA_BROKER:?KAFKA_BROKER is not set}"
for t in x-stream-nvda x-stream-intc x-stream-ant; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$KAFKA_BROKER" --create --if-not-exists \
    --topic "$t" --partitions 3 --replication-factor 1 \
    --config message.timestamp.type=LogAppendTime \
    --config retention.ms=604800000
done
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$KAFKA_BROKER" --describe