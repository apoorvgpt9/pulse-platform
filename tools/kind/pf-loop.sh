#!/usr/bin/env bash
# Keep one `kubectl port-forward` up for the length of a test run: kubectl exits as soon as a single forwarded
# connection fails ("lost connection to pod"), so it is restarted after a second (host access only, ADR 0020).
#   tools/kind/pf-loop.sh <namespace> <target> <local:remote>
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.data/kubeconfig}"
while true; do
  "$ROOT/.tools/kubectl/kubectl" port-forward -n "$1" "$2" "$3"
  echo "port-forward $1 $2 $3 exited ($?), restarting"
  sleep 1
done
