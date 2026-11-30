#!/usr/bin/env bash
# Start Tier A Kafka (KRaft). Formats the storage directory on first start.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PULSE_DATA="${PULSE_DATA:-$ROOT/.data}"
K="$ROOT/.tools/kafka"
CONF="$PULSE_DATA/kafka-server.properties"
mkdir -p "$PULSE_DATA/kafka" "$PULSE_DATA/logs/kafka"
sed "s#\${PULSE_DATA}#$PULSE_DATA#g" "$ROOT/infra/local/kafka/server.properties" > "$CONF"
if [ ! -f "$PULSE_DATA/kafka/meta.properties" ]; then
  "$K/bin/kafka-storage.sh" format --standalone -t "$("$K/bin/kafka-storage.sh" random-uuid)" -c "$CONF"
fi
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms768m -Xmx768m}"
export LOG_DIR="$PULSE_DATA/logs/kafka"
exec "$K/bin/kafka-server-start.sh" "$CONF"
