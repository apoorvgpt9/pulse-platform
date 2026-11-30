#!/usr/bin/env bash
# Start a Tier A Flink process in the foreground: `flink.sh jobmanager` or `flink.sh taskmanager`.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PULSE_DATA="${PULSE_DATA:-$ROOT/.data}"
ROLE="$1"
export FLINK_CONF_DIR="$PULSE_DATA/flink-conf"
export FLINK_LOG_DIR="$PULSE_DATA/logs/flink"
mkdir -p "$FLINK_CONF_DIR" "$FLINK_LOG_DIR" "$PULSE_DATA/flink/checkpoints" "$PULSE_DATA/flink/savepoints"
sed "s#\${PULSE_DATA}#$PULSE_DATA#g" "$ROOT/infra/local/flink/config.yaml" > "$FLINK_CONF_DIR/config.yaml"
cp -n "$ROOT/.tools/flink/conf/"log4j*.properties "$FLINK_CONF_DIR/" 2>/dev/null || true
"$ROOT/tools/local/install-flink-lib.sh" >/dev/null
exec "$ROOT/.tools/flink/bin/$ROLE.sh" start-foreground
