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
forward() {  # forward <namespace> <target> <local:remote>, restarted whenever kubectl drops it (pf-loop.sh)
  pgrep -f "pf-loop.sh $1 $2 $3" >/dev/null && return
  (nohup "$ROOT/tools/kind/pf-loop.sh" "$1" "$2" "$3" > "$ROOT/.data/logs/pf-$(echo "$2" | tr '/' '-').log" 2>&1 &)
}
# bare port-forwards from an earlier run (not supervised) hold the ports: replace them
pgrep -f "kubectl port-forward -n pulse" >/dev/null && ! pgrep -f "pf-loop.sh" >/dev/null && \
  pkill -f "kubectl port-forward -n pulse" || true
forward pulse-data svc/registry 18081:8080
forward pulse-data svc/pulse-pg-rw 15432:5432
# the lake: pyiceberg follows the catalog's own endpoints (signer URL, S3 endpoint), which are in-cluster names;
# forward them on the same ports and resolve the names to localhost (test harness only, ADR 0020)
forward pulse-data svc/lakekeeper 8181:8181
forward pulse-data svc/rustfs 9000:9000
if ! grep -q "lakekeeper.pulse-data.svc" /etc/hosts 2>/dev/null; then
  HOSTS_LINE="127.0.0.1 lakekeeper.pulse-data.svc rustfs.pulse-data.svc  # pulse tier B host access"
  if [ -w /etc/hosts ]; then echo "$HOSTS_LINE" >> /etc/hosts
  else echo "$HOSTS_LINE" | sudo -n tee -a /etc/hosts >/dev/null; fi   # CI runners: not root, passwordless sudo
fi
forward pulse svc/pulse-rest 18082:8081
NODE_IP="$("$K" get nodes -l '!node-role.kubernetes.io/control-plane' -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')"
PG_APP="$("$K" -n pulse-data get secret pulse-pg-app -o jsonpath='{.data.password}' | base64 -d)"
PG_POLICY="$("$K" -n pulse-data get secret pulse-pg-policy -o jsonpath='{.data.password}' | base64 -d)"
S3_ACCESS="$("$K" -n pulse-data get secret pulse-s3 -o jsonpath='{.data.access-key}' | base64 -d)"
S3_SECRET="$("$K" -n pulse-data get secret pulse-s3 -o jsonpath='{.data.secret-key}' | base64 -d)"
# Postgres TLS is off on the host side only: when a TLS session closes, the server resets the TCP connection
# (unread close_notify), and kubectl port-forward exits on any reset. Measured 2026-11-30: 10/20 TLS connections
# failed, 20/20 plain ones succeeded. The tunnel itself (kubectl -> API server -> kubelet) is TLS; in-cluster
# clients keep TLS to Postgres.
umask 077
cat > "$OUT/env" <<EOV
export PULSE_PROFILE=kind-host
export PULSE_KAFKA__BOOTSTRAP=$NODE_IP:32100
export PULSE_KAFKA__SSL_CA=$OUT/ca.crt
export PULSE_KAFKA__SSL_CERT=$OUT/user.crt
export PULSE_KAFKA__SSL_KEY=$OUT/user.key
export PULSE_POSTGRES__PULSE_DSN=postgresql://pulse_app:$PG_APP@localhost:15432/pulse?sslmode=disable
export PULSE_POSTGRES__POLICY_ADMIN_DSN=postgresql://policy_admin:$PG_POLICY@localhost:15432/policy_admin?sslmode=disable
export PULSE_S3__ACCESS_KEY=$S3_ACCESS
export PULSE_S3__SECRET_KEY=$S3_SECRET
EOV
sleep 2
echo "host access ready: source $OUT/env (Kafka at $NODE_IP:32100)"
