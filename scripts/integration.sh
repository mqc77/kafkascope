#!/usr/bin/env bash
# End-to-end smoke test against a real Kafka broker.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${KAFKA_PORT:-19092}"
CONTAINER="${KAFKA_CONTAINER:-kafkascope-kafka}"
BOOTSTRAP="127.0.0.1:${PORT}"
TOPIC="kafkascope-it-$$"
GROUP="kafkascope-group-$$"
CLI="target/debug/kafkascope-cli"

cleanup() {
  "$ROOT/scripts/dev-kafka.sh" down >/dev/null 2>&1 || true
}
trap cleanup EXIT

cargo build -p kafkascope-cli
"$ROOT/scripts/dev-kafka.sh" up

docker exec "$CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null

echo "1/5 topics"
TOPICS_OUT="$("$CLI" topics --bootstrap "$BOOTSTRAP")"
grep -q "$TOPIC" <<<"$TOPICS_OUT"

echo "2/5 produce + consume"
"$CLI" seed --bootstrap "$BOOTSTRAP" --topic "$TOPIC" --partition 0 --count 1000 >/dev/null
CONSUME_OUT="$("$CLI" consume --bootstrap "$BOOTSTRAP" --topic "$TOPIC" --partition 0 --limit 5)"
grep -q "seed-00000000" <<<"$CONSUME_OUT"

echo "3/5 fetch benchmark"
BENCH_OUT="$("$CLI" bench --bootstrap "$BOOTSTRAP" --topic "$TOPIC" --partition 0 --count 1000)"
grep -q "fetched 1000/1000" <<<"$BENCH_OUT"

echo "4/5 consumer group lag"
docker exec "$CONTAINER" /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic "$TOPIC" --from-beginning --max-messages 200 \
  --group "$GROUP" --timeout-ms 20000 >/dev/null 2>&1
LAG_OUT="$("$CLI" lag --bootstrap "$BOOTSTRAP" --group "$GROUP")"
grep -q "group $GROUP" <<<"$LAG_OUT"

echo "5/5 health"
HEALTH_OUT="$("$CLI" health --bootstrap "$BOOTSTRAP")"
grep -q "checked" <<<"$HEALTH_OUT"

echo "integration passed"
