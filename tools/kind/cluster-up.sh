#!/usr/bin/env bash
# Create the Tier B kind cluster (idempotent). Platform components are installed by Argo CD afterwards.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PATH="$ROOT/.tools/kind:$ROOT/.tools/kubectl:$ROOT/.tools/helm:$PATH"
KIND="$ROOT/.tools/kind/kind-linux-amd64"
docker info >/dev/null 2>&1 || { echo "docker daemon not running (start it: nohup dockerd > .data/logs/dockerd.log 2>&1 &)"; exit 1; }
sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576 >/dev/null 2>&1 || true
docker network inspect kind >/dev/null 2>&1 || docker network create kind --subnet 172.30.0.0/16 --gateway 172.30.0.1 \
  -o com.docker.network.bridge.enable_ip_masquerade=true -o com.docker.network.driver.mtu=1500
"$ROOT/tools/kind/mirrors.sh"
mkdir -p "$ROOT/.data"
sed "s#@@ROOT@@#$ROOT#g" "$ROOT/infra/kind/cluster.yaml.tmpl" > "$ROOT/.data/kind-cluster.yaml"
if ! "$KIND" get clusters 2>/dev/null | grep -qx pulse; then
  "$KIND" create cluster --config "$ROOT/.data/kind-cluster.yaml" --wait 180s
fi
"$KIND" get kubeconfig --name pulse > "$ROOT/.data/kubeconfig"
echo "export KUBECONFIG=$ROOT/.data/kubeconfig"
