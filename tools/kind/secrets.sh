#!/usr/bin/env bash
# Generate PULSE's Tier B secrets in the cluster (random, never written to Git or to disk outside .data/).
# Idempotent: an existing secret is kept, so re-running never rotates passwords under running services.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
K="$ROOT/.tools/kubectl/kubectl"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.data/kubeconfig}"
rand() { head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 24; }
ensure() {  # ensure <namespace> <name> <key=value>...
  local ns="$1" name="$2"; shift 2
  "$K" get namespace "$ns" >/dev/null 2>&1 || "$K" create namespace "$ns" >/dev/null
  if "$K" -n "$ns" get secret "$name" >/dev/null 2>&1; then return; fi
  local args=()
  for kv in "$@"; do args+=(--from-literal="$kv"); done
  "$K" -n "$ns" create secret generic "$name" "${args[@]}" >/dev/null
  echo "created secret $ns/$name"
}
copy() {  # copy <from-ns> <name> <to-ns>
  "$K" get namespace "$3" >/dev/null 2>&1 || "$K" create namespace "$3" >/dev/null
  "$K" -n "$3" get secret "$2" >/dev/null 2>&1 && return
  "$K" -n "$1" get secret "$2" -o json | python3 -c "
import json,sys; s=json.load(sys.stdin); m=s['metadata']
s['metadata']={'name':m['name'],'namespace':'$3'}; print(json.dumps(s))" | "$K" apply -f - >/dev/null
  echo "copied secret $2: $1 -> $3"
}
PG_APP="$(rand)"; PG_POLICY="$(rand)"; PG_DBZ="$(rand)"
ensure pulse-data pulse-pg-app username=pulse_app "password=$PG_APP"
ensure pulse-data pulse-pg-policy username=policy_admin "password=$PG_POLICY"
ensure pulse-data pulse-pg-debezium username=debezium "password=$PG_DBZ"
ensure pulse-data pulse-s3 access-key="pulse$(rand | head -c 12)" secret-key="$(rand)"
LK_DB="postgresql://pulse_app:$("$K" -n pulse-data get secret pulse-pg-app -o jsonpath='{.data.password}' | base64 -d)@pulse-pg-rw.pulse-data.svc:5432/lakekeeper"
ensure pulse-data pulse-lakekeeper "LAKEKEEPER__PG_DATABASE_URL_READ=$LK_DB" "LAKEKEEPER__PG_DATABASE_URL_WRITE=$LK_DB" \
  "LAKEKEEPER__PG_ENCRYPTION_KEY=$(rand)$(rand)"
# the services and Connect live in `pulse` (with Kafka); they need the Postgres passwords there too
for s in pulse-pg-app pulse-pg-policy pulse-pg-debezium pulse-s3; do copy pulse-data "$s" pulse; done
echo "secrets ready"
