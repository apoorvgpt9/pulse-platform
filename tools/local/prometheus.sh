#!/usr/bin/env bash
# Tier A Prometheus (metrics + SLO rules). ADR 0018.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
mkdir -p .data/prometheus
exec "$ROOT/.tools/prometheus/prometheus" --config.file="$ROOT/infra/local/prometheus/prometheus.yml" \
  --storage.tsdb.path="$ROOT/.data/prometheus" --storage.tsdb.retention.time=7d \
  --web.listen-address=127.0.0.1:9090 --log.level=warn
