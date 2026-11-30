#!/usr/bin/env bash
# Wait until every enabled process-compose process is Running and (if it has a probe) Ready.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PC="$ROOT/.tools/process-compose/process-compose"
deadline=$((SECONDS + ${1:-300}))
while [ $SECONDS -lt $deadline ]; do
  state=$("$PC" process list -o json 2>/dev/null | python3 -c '
import json, sys
ps = json.load(sys.stdin)
bad = [p["name"] for p in ps if not p.get("is_disabled") and p["status"] not in ("Disabled", "Completed")
       and (p["status"] != "Running" or (p.get("has_ready_probe") and p.get("is_ready") != "Ready"))]
print(" ".join(bad))' 2>/dev/null || echo "process-compose-not-up")
  if [ -z "$state" ]; then echo "all Tier A processes healthy"; exit 0; fi
  sleep 3
done
echo "timed out waiting for: $state" >&2
exit 1
