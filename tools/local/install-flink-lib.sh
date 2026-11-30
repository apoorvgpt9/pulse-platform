#!/usr/bin/env bash
# Put the extra jars Flink must load parent-first into the Tier A Flink distribution's lib/.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
for j in "$ROOT"/.tools/flink-lib/*/*.jar; do cp -u "$j" "$ROOT/.tools/flink/lib/"; done
ls "$ROOT/.tools/flink/lib" | grep -E "hadoop" || true
