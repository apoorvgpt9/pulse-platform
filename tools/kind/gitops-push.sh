#!/usr/bin/env bash
# Assemble the GitOps repository Argo CD reconciles (ADR 0019) and push it to the in-cluster Gitea.
#
# The cluster cannot reach chart repositories or GitHub, so the repository is self-contained: infra/gitops
# (Applications, values, platform manifests), the Kafka resources rendered from config/ (infra/strimzi), and the
# operator charts, vendored here with `helm pull` on the host. Charts are not committed to the project repository;
# they exist only in this generated repository. @@TAG@@ becomes the PULSE image tag (tools/images/build.sh).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.data/kubeconfig}"
H="$ROOT/.tools/helm/helm"
K="$ROOT/.tools/kubectl/kubectl"
REPO="$ROOT/.data/gitops"
TAG="$(cat "$ROOT/.data/images/TAG")"
PW="$(cat "$ROOT/.data/gitea-admin.pw")"
CHARTS="$ROOT/.data/charts"

vendor() {  # vendor <dir> <pull args...>
  local dir="$1"; shift
  [ -d "$CHARTS/$dir" ] && return
  mkdir -p "$CHARTS/tmp" && "$H" pull "$@" --untar --untardir "$CHARTS/tmp" >/dev/null
  mv "$CHARTS/tmp/"* "$CHARTS/$dir" && rmdir "$CHARTS/tmp"
  echo "vendored chart $dir"
}
mkdir -p "$CHARTS" "$ROOT/.data/logs"   # .data/logs does not exist yet on a fresh clone (CI)
vendor strimzi-kafka-operator oci://quay.io/strimzi-helm/strimzi-kafka-operator --version 1.3.1
vendor cloudnative-pg cloudnative-pg --repo https://cloudnative-pg.github.io/charts --version "${PULSE_CNPG_CHART:-0.29.2}"
vendor keda keda --repo https://kedacore.github.io/charts --version 2.21.1
vendor cert-manager cert-manager --repo https://charts.jetstack.io --version v1.21.3
vendor chaos-mesh chaos-mesh --repo https://charts.chaos-mesh.org --version 2.8.9
[ -d "$CHARTS/flink-kubernetes-operator" ] || cp -r "$ROOT/.tools/charts/flink-kubernetes-operator" "$CHARTS/"

rm -rf "$REPO" && mkdir -p "$REPO"
cp -r "$ROOT/infra/gitops/apps" "$ROOT/infra/gitops/values" "$ROOT/infra/gitops/platform" "$REPO/"
cp "$ROOT/infra/strimzi/kafka.yaml" "$REPO/platform/kafka/kafka.yaml"
cp "$ROOT/infra/strimzi/generated/topics.yaml" "$REPO/platform/kafka/topics.yaml"
cp "$ROOT/infra/strimzi/generated/users.yaml" "$REPO/platform/kafka/users.yaml"
cp -r "$CHARTS" "$REPO/charts"
grep -rl '@@TAG@@' "$REPO" | xargs -r sed -i "s/@@TAG@@/$TAG/g"

cd "$REPO"
git init -q -b main
git -c user.name="PULSE GitOps" -c user.email="gitops@pulse.invalid" add -A
git -c user.name="PULSE GitOps" -c user.email="gitops@pulse.invalid" commit -q -m "PULSE platform at image tag $TAG"
pgrep -f "port-forward svc/gitea-http 3300" >/dev/null || ("$K" -n gitea port-forward svc/gitea-http 3300:3000 \
  > "$ROOT/.data/logs/pf-gitea.log" 2>&1 &)
for _ in $(seq 1 30); do (: < /dev/tcp/127.0.0.1/3300) 2>/dev/null && break; sleep 1; done   # up to 30 s
git -c credential.helper= push -q -f "http://pulse-admin:$PW@localhost:3300/pulse-admin/pulse-gitops.git" main
echo "pushed $(git rev-parse --short HEAD) to gitea (image tag $TAG)"
