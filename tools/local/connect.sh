#!/usr/bin/env bash
# Tier A Kafka Connect worker (from the Kafka tarball) with the Debezium Postgres plugin.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PULSE_DATA="${PULSE_DATA:-$ROOT/.data}"
mkdir -p "$PULSE_DATA/logs/connect"
CONF="$PULSE_DATA/connect-distributed.properties"
sed "s#\${PULSE_ROOT}#$ROOT#g" "$ROOT/infra/local/connect/connect-distributed.properties" > "$CONF"
export KAFKA_HEAP_OPTS="${CONNECT_HEAP_OPTS:--Xms256m -Xmx512m}"
export LOG_DIR="$PULSE_DATA/logs/connect"
exec "$ROOT/.tools/kafka/bin/connect-distributed.sh" "$CONF"
