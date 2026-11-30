#!/usr/bin/env bash
# Build PULSE's own images for Tier B and push them to the local registry (localhost:5010; kind nodes pull it
# through infra/kind/certs.d). Offline-friendly: dependencies are resolved on the host (ADR 0005).
#   tools/images/build.sh [python] [flink] [connect]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
REG="${PULSE_REGISTRY:-localhost:5010}"
TAG="${PULSE_IMAGE_TAG:-$(git -C "$ROOT" rev-parse --short HEAD)}"
WORK="$ROOT/.data/images"
want="${*:-python flink connect}"
mkdir -p "$WORK"

base() {  # base <upstream image>: a copy in the local registry, so builds never depend on Docker Hub's rate limit
  local src="$1" dst="$REG/base/${1##*/}"
  if ! docker manifest inspect --insecure "$dst" >/dev/null 2>&1; then
    docker image inspect "$src" >/dev/null 2>&1 || docker pull -q "$src" >/dev/null
    docker tag "$src" "$dst" && docker push -q "$dst" >/dev/null
  fi
  echo "$dst"
}

build_python() {
  local ctx="$WORK/python"
  rm -rf "$ctx" && mkdir -p "$ctx/app"
  # resolve the subset against the project's lock (same versions as Tier A), for the image's platform
  (cd "$ROOT" && uv export --frozen --no-dev --no-hashes --no-emit-project > "$ctx/lock.txt")
  python3 - "$ROOT/infra/images/python/requirements.txt" "$ctx/lock.txt" "$ctx/pins.txt" <<'PY'
import re, sys
wanted = [l.split("#")[0].strip() for l in open(sys.argv[1]) if l.split("#")[0].strip()]
names = {re.split(r"[\[<>=!~ ]", w)[0].lower().replace("_", "-") for w in wanted}
pins = {}
for line in open(sys.argv[2]):
    line = line.strip()
    if not line or line.startswith("#") or "==" not in line:
        continue
    name = re.split(r"[\[<>=!~ ;]", line)[0].lower().replace("_", "-")
    pins[name] = line.split(";")[0].strip()
out = []
for w in wanted:
    n = re.split(r"[\[<>=!~ ]", w)[0].lower().replace("_", "-")
    extra = w[len(re.split(r"[\[<>=!~ ]", w)[0]):] if "[" in w else ""
    ver = pins[n].split("==", 1)[1] if n in pins else None
    out.append(f"{n}{extra}=={ver}" if ver else w)
open(sys.argv[3], "w").write("\n".join(out) + "\n")
PY
  uv pip install --quiet --target "$ctx/site-packages" --python-platform x86_64-manylinux_2_28 --python-version 3.12 \
    --only-binary :all: -r "$ctx/pins.txt"
  # LightGBM links the OpenMP runtime (libgomp.so.1), which python:slim lacks and apt cannot fetch here; take the
  # portable copy bundled in the pinned scikit-learn manylinux wheel (needs only GLIBC_2.17)
  local sk; sk="$(grep -i '^scikit-learn==' "$ctx/lock.txt" | head -1 | cut -d' ' -f1)"
  uv pip install --quiet --target "$ctx/gomp" --python-platform x86_64-manylinux_2_28 --python-version 3.12 \
    --only-binary :all: --no-deps "$sk"
  mkdir -p "$ctx/lib" && cp "$ctx"/gomp/scikit_learn.libs/libgomp-*.so* "$ctx/lib/libgomp.so.1" && rm -rf "$ctx/gomp"
  cp -r "$ROOT/src" "$ROOT/config" "$ROOT/schemas" "$ctx/app/"
  mkdir -p "$ctx/app/infra/local/postgres" && cp "$ROOT"/infra/local/postgres/*.sql "$ctx/app/infra/local/postgres/"
  mkdir -p "$ctx/app/.data" && cp -r "$ROOT/.data/models" "$ctx/app/.data/models"
  find "$ctx/app" -name __pycache__ -prune -exec rm -rf {} +
  cp "$ROOT/infra/images/python/Dockerfile" "$ctx/Dockerfile"
  docker build -q --build-arg BASE="$(base python:3.12.16-slim-bookworm)" -t "$REG/pulse/services:$TAG" "$ctx" \
    && docker push -q "$REG/pulse/services:$TAG"
}

build_flink() {
  local ctx="$WORK/flink"
  rm -rf "$ctx" && mkdir -p "$ctx/lib" "$ctx/usrlib"
  cp "$ROOT"/.tools/flink-lib/*/*.jar "$ctx/lib/"
  for j in temporal-policy features sla-timers iceberg-sink; do
    cp "$ROOT/flink/jobs/$j/build/libs/$j-0.1.0.jar" "$ctx/usrlib/"
  done
  cp "$ROOT/infra/images/flink/Dockerfile" "$ctx/Dockerfile"
  docker build -q --build-arg BASE="$(base flink:2.3.0-java21)" -t "$REG/pulse/flink:$TAG" "$ctx" \
    && docker push -q "$REG/pulse/flink:$TAG"
}

build_connect() {
  local ctx="$WORK/connect"
  rm -rf "$ctx" && mkdir -p "$ctx/plugins"
  cp -r "$ROOT/.tools/connect-plugins/debezium-connector-postgres" "$ctx/plugins/"
  cp "$ROOT/infra/images/connect/Dockerfile" "$ctx/Dockerfile"
  docker build -q --build-arg BASE="$(base quay.io/strimzi/kafka:1.3.1-kafka-4.3.2)" -t "$REG/pulse/connect:$TAG" \
    "$ctx" && docker push -q "$REG/pulse/connect:$TAG"
}

for w in $want; do "build_$w"; echo "built $REG/pulse/$w:$TAG" | sed 's#/python:#/services:#'; done
echo "$TAG" > "$WORK/TAG"
