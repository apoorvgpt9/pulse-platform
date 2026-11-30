#!/usr/bin/env bash
# Tier A ClickHouse server (native binary from packages.clickhouse.com, docs/versions.md). ADR 0016.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
mkdir -p .data/clickhouse/tmp .data/clickhouse/user_files .data/clickhouse/format_schemas
exec "$ROOT/.tools/clickhouse/usr/bin/clickhouse" server --config-file="$ROOT/infra/local/clickhouse/config.xml"
