#!/usr/bin/env bash
# Tier B from zero (idempotent, PLAN.md Phase 11): kind cluster -> PULSE images -> Gitea + Argo CD -> secrets ->
# the GitOps repository -> the app-of-apps. Everything after Argo CD is reconciled from Git (ADR 0019).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PATH="$ROOT/.tools/kind:$ROOT/.tools/kubectl:$ROOT/.tools/helm:$PATH"
KIND="$ROOT/.tools/kind/kind-linux-amd64"
docker info >/dev/null 2>&1 || { echo "docker daemon not running (start it: nohup dockerd > .data/logs/dockerd.log 2>&1 &)"; exit 1; }
# four kind nodes need more inotify instances than the default 128 (root here; sudo on CI runners)
sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576 >/dev/null 2>&1 || \
  sudo -n sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576 >/dev/null 2>&1 || true
docker network inspect kind >/dev/null 2>&1 || docker network create kind --subnet 172.30.0.0/16 --gateway 172.30.0.1 \
  -o com.docker.network.bridge.enable_ip_masquerade=true -o com.docker.network.driver.mtu=1500
# the pinned cluster tools and the Flink operator chart are not part of `make setup` (default: false in
# tools.lock.json): fetch them here, checked against their SHA-256 (a no-op when present)
"$ROOT/.venv/bin/python" "$ROOT/tools/fetch.py" kind kubectl helm flink-operator-chart
"$ROOT/tools/kind/mirrors.sh"
mkdir -p "$ROOT/.data"
sed "s#@@ROOT@@#$ROOT#g" "$ROOT/infra/kind/cluster.yaml.tmpl" > "$ROOT/.data/kind-cluster.yaml"
if ! "$KIND" get clusters 2>/dev/null | grep -qx pulse; then
  "$KIND" create cluster --config "$ROOT/.data/kind-cluster.yaml" --wait 180s
fi
"$KIND" get kubeconfig --name pulse > "$ROOT/.data/kubeconfig"
echo "export KUBECONFIG=$ROOT/.data/kubeconfig"
export KUBECONFIG="$ROOT/.data/kubeconfig"
K="$ROOT/.tools/kubectl/kubectl"
H="$ROOT/.tools/helm/helm"
[ "${PULSE_SKIP_IMAGES:-0}" = "1" ] || "$ROOT/tools/images/build.sh"

# Gitea (in-cluster Git server) and its admin account
"$K" apply -f "$ROOT/infra/kind/gitea/gitea.yaml" >/dev/null
"$K" -n gitea rollout status deploy/gitea --timeout=300s >/dev/null
[ -f "$ROOT/.data/gitea-admin.pw" ] || python3 -c "import secrets; print(secrets.token_urlsafe(18))" > "$ROOT/.data/gitea-admin.pw"
chmod 600 "$ROOT/.data/gitea-admin.pw"
"$K" -n gitea exec deploy/gitea -- gitea admin user create --admin --username pulse-admin \
  --password "$(cat "$ROOT/.data/gitea-admin.pw")" --email pulse-admin@pulse.invalid --must-change-password=false \
  >/dev/null 2>&1 || true

# Argo CD (Phase 0 spike 7 settings: no dex/notifications/applicationset, Valkey as its cache)
"$H" repo add argo https://argoproj.github.io/argo-helm >/dev/null 2>&1 || true
"$H" upgrade --install argocd argo/argo-cd --version 10.20.0 -n argocd --create-namespace \
  --set dex.enabled=false --set notifications.enabled=false --set applicationSet.replicas=0 \
  --set redis.image.repository=valkey/valkey --set redis.image.tag=9.2.1 \
  --set 'configs.params.server\.insecure=true' --set controller.resources.limits.memory=512Mi \
  --set repoServer.resources.limits.memory=256Mi --set server.resources.limits.memory=256Mi --wait --timeout 10m >/dev/null

"$ROOT/tools/kind/secrets.sh"
"$ROOT/tools/kind/gitops-push.sh"
"$K" apply -f "$ROOT/infra/gitops/root.yaml" >/dev/null
echo "app-of-apps applied; waiting for the applications to become Synced and Healthy"
"$ROOT/.venv/bin/python" "$ROOT/tools/kind/wait_apps.py" --timeout "${PULSE_SYNC_TIMEOUT:-1800}"
