#!/usr/bin/env bash
# Tier A Tempo (traces). ADR 0018.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
mkdir -p .data/tempo/wal .data/tempo/blocks
exec "$ROOT/.tools/tempo/tempo" -config.file="$ROOT/infra/local/tempo/tempo.yaml"
