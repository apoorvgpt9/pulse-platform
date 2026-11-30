#!/usr/bin/env bash
# Validate the B6 manifests (infra/dr) against the live API server and the installed Strimzi CRDs, without
# creating anything except the empty pulse-b namespace (a namespaced dry run needs its namespace to exist).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.data/kubeconfig}"
K="$ROOT/.tools/kubectl/kubectl"
OUT="$ROOT/docs/_generated/dr"
mkdir -p "$OUT"
"$K" create namespace pulse-b --dry-run=client -o yaml | "$K" apply -f - >/dev/null
{
  echo "# kubectl apply --dry-run=server (Kubernetes $("$K" version -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["serverVersion"]["gitVersion"])'), $(date -u +%Y-%m-%dT%H:%M:%SZ))"
  "$K" apply --dry-run=server -f "$ROOT/infra/dr/kafka-region-b.yaml" -f "$ROOT/infra/dr/users.yaml" \
    -f "$ROOT/infra/dr/mirrormaker2.yaml"
} | tee "$OUT/validate.txt"
