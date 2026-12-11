#!/usr/bin/env bash
# Start/stop a single-node KRaft Kafka for local development and tests.
set -euo pipefail

NAME="${KAFKA_CONTAINER:-kafkascope-kafka}"
PORT="${KAFKA_PORT:-19092}"
IMAGE="${KAFKA_IMAGE:-apache/kafka:latest}"

case "${1:-up}" in
  up)
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    docker run -d --name "$NAME" -p "${PORT}:19092" \
      -e KAFKA_NODE_ID=1 \
      -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:19092 \
      -e KAFKA_ADVERTISED_LISTENERS="INTERNAL://localhost:9092,EXTERNAL://127.0.0.1:${PORT}" \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      "$IMAGE" >/dev/null

    for _ in $(seq 1 60); do
      if docker exec "$NAME" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
        echo "Kafka ready at 127.0.0.1:${PORT}"
        exit 0
      fi
      sleep 1
    done
    echo "Kafka did not become ready; recent logs:" >&2
    docker logs --tail 60 "$NAME" >&2 || true
    exit 1
    ;;
  down)
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    echo "Kafka container removed"
    ;;
  logs)
    docker logs -f "$NAME"
    ;;
  *)
    echo "usage: $0 [up|down|logs]" >&2
    exit 2
    ;;
esac
