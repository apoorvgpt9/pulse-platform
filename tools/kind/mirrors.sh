#!/usr/bin/env bash
# Pull-through registry caches for the kind cluster (Tier B).
#
# Why: kind node containers cannot reach this machine's egress proxy, and Docker Hub rate-limits
# anonymous pulls (100/h on a shared IP, measured 2026-11-30). These caches run on the HOST network,
# so they can use the proxy; nodes reach them through the kind bridge gateway (172.30.0.1). Each image
# is fetched from upstream once, then served locally. Port 5010 is a plain registry for PULSE's images.
set -euo pipefail
GW="${PULSE_KIND_GATEWAY:-172.30.0.1}"
CA="${PULSE_PROXY_CA:-/root/.ccr/ca-bundle.crt}"
IMAGE="registry:3.1.2"
declare -A UPSTREAM=([5011]=https://registry-1.docker.io [5012]=https://quay.io [5013]=https://ghcr.io [5014]=https://registry.k8s.io [5015]=https://public.ecr.aws)
start() {
  local name="$1" port="$2" remote="${3:-}"
  if docker ps --format '{{.Names}}' | grep -qx "$name"; then return; fi
  docker rm -f "$name" >/dev/null 2>&1 || true
  local args=(-d --restart unless-stopped --name "$name" --network host -v "$name:/var/lib/registry"
    -e REGISTRY_HTTP_ADDR="0.0.0.0:$port" -e REGISTRY_HTTP_DEBUG_ADDR="127.0.0.1:$((port + 1000))"
    -e OTEL_TRACES_EXPORTER=none)
  if [ -n "$remote" ]; then
    args+=(-e REGISTRY_PROXY_REMOTEURL="$remote" -e HTTPS_PROXY="${HTTPS_PROXY:-}" -e NO_PROXY="localhost,127.0.0.1,$GW")
    [ -f "$CA" ] && args+=(-v "$CA:/etc/ssl/certs/ca-certificates.crt:ro")
  fi
  docker run "${args[@]}" "$IMAGE" >/dev/null
  echo "started $name on :$port ${remote:+(cache of $remote)}"
}
start pulse-registry 5010
for port in "${!UPSTREAM[@]}"; do start "pulse-mirror-$port" "$port" "${UPSTREAM[$port]}"; done
