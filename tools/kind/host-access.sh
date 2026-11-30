#!/usr/bin/env bash
# Host access to Tier B for tests and the load generator (ADR 0020): extracts the test-only `harness` KafkaUser
# certificate and the cluster CA into .data/kind/, starts port-forwards for the registry, Postgres, the lake and
# the Flink REST API, and writes the environment to .data/kind/env (source it, or let tests read it).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.data/kubeconfig}"
K="$ROOT/.tools/kubectl/kubectl"
OUT="$ROOT/.data/kind"
mkdir -p "$OUT" "$ROOT/.data/logs"
chmod 700 "$OUT"
"$K" -n pulse get secret harness -o jsonpath='{.data.user\.crt}' | base64 -d > "$OUT/user.crt"
"$K" -n pulse get secret harness -o jsonpath='{.data.user\.key}' | base64 -d > "$OUT/user.key"
"$K" -n pulse get secret pulse-cluster-ca-cert -o jsonpath='{.data.ca\.crt}' | base64 -d > "$OUT/ca.crt"
chmod 600 "$OUT"/*.crt "$OUT"/*.key
forward() {  # forward <namespace> <target> <local:remote>
  pgrep -f "port-forward -n $1 $2 $3" >/dev/null && return
  ("$K" port-forward -n "$1" "$2" "$3" > "$ROOT/.data/logs/pf-$(echo "$2" | tr '/' '-').log" 2>&1 &)
}
forward pulse-data svc/registry 18081:8080
forward pulse-data svc/pulse-pg-rw 15432:5432
# the lake: pyiceberg follows the catalog's own endpoints (signer URL, S3 endpoint), which are in-cluster names;
# forward them on the same ports and resolve the names to localhost (test harness only, ADR 0020)
forward pulse-data svc/lakekeeper 8181:8181
forward pulse-data svc/rustfs 9000:9000
grep -q "lakekeeper.pulse-data.svc" /etc/hosts 2>/dev/null || \
  echo "127.0.0.1 lakekeeper.pulse-data.svc rustfs.pulse-data.svc  # pulse tier B host access" >> /etc/hosts
forward pulse svc/pulse-rest 18082:8081
NODE_IP="$("$K" get nodes -l '!node-role.kubernetes.io/control-plane' -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')"
PG_APP="$("$K" -n pulse-data get secret pulse-pg-app -o jsonpath='{.data.password}' | base64 -d)"
PG_POLICY="$("$K" -n pulse-data get secret pulse-pg-policy -o jsonpath='{.data.password}' | base64 -d)"
S3_ACCESS="$("$K" -n pulse-data get secret pulse-s3 -o jsonpath='{.data.access-key}' | base64 -d)"
S3_SECRET="$("$K" -n pulse-data get secret pulse-s3 -o jsonpath='{.data.secret-key}' | base64 -d)"
umask 077
cat > "$OUT/env" <<EOV
export PULSE_PROFILE=kind-host
export PULSE_KAFKA__BOOTSTRAP=$NODE_IP:32100
export PULSE_KAFKA__SSL_CA=$OUT/ca.crt
export PULSE_KAFKA__SSL_CERT=$OUT/user.crt
export PULSE_KAFKA__SSL_KEY=$OUT/user.key
export PULSE_POSTGRES__PULSE_DSN=postgresql://pulse_app:$PG_APP@localhost:15432/pulse
export PULSE_POSTGRES__POLICY_ADMIN_DSN=postgresql://policy_admin:$PG_POLICY@localhost:15432/policy_admin
export PULSE_S3__ACCESS_KEY=$S3_ACCESS
export PULSE_S3__SECRET_KEY=$S3_SECRET
EOV
sleep 2
echo "host access ready: source $OUT/env (Kafka at $NODE_IP:32100)"
