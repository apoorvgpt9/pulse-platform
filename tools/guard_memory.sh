#!/usr/bin/env bash
# Refuse to start a heavy workload when available memory is below $1 MiB (PLAN.md rule 16, ADR 0006).
set -euo pipefail
need="${1:?usage: guard_memory.sh <MiB>}"
avail=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
if [ "$avail" -lt "$need" ]; then
  echo "refusing: ${avail} MiB available, ${need} MiB required (stop Tier A/B or a build first; see ADR 0006)" >&2
  exit 3
fi
echo "memory ok: ${avail} MiB available (need ${need})"
