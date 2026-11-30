#!/usr/bin/env bash
# Tier A Grafana (dashboards over Prometheus and Tempo). ADR 0018.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
export PULSE_ROOT="$ROOT"
mkdir -p .data/grafana
exec "$ROOT/.tools/grafana/bin/grafana" server --homepath "$ROOT/.tools/grafana" --config "$ROOT/infra/local/grafana/grafana.ini"
