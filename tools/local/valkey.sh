#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PULSE_DATA="${PULSE_DATA:-$ROOT/.data}"
mkdir -p "$PULSE_DATA/valkey"
cd "$PULSE_DATA/valkey"
exec valkey-server "$ROOT/infra/local/valkey/valkey.conf"
