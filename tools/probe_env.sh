#!/usr/bin/env bash
# Probe the build machine (PLAN.md Phase 0). Output is captured verbatim into docs/_generated/.
set -uo pipefail
echo "# environment probe, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "## cpu"; nproc; lscpu | grep -E "Model name|Thread|Core|Socket|Hypervisor" | sed 's/  */ /g'
echo "## memory"; free -m | sed 's/  */ /g'
echo "## swap"; swapon --show 2>/dev/null || echo "none"
echo "## disk (workspace)"; df -h "$(dirname "$0")/.." | sed 's/  */ /g'
echo "## kernel / cgroup"; uname -r; stat -fc %T /sys/fs/cgroup/; echo "cgroup version: $( [ "$(stat -fc %T /sys/fs/cgroup/)" = cgroup2fs ] && echo v2 || echo v1)"
echo "## os"; grep PRETTY_NAME /etc/os-release
echo "## docker"; docker version --format 'client {{.Client.Version}} server {{.Server.Version}}' 2>&1 | head -1
docker info --format 'storage={{.Driver}} cgroupdriver={{.CgroupDriver}} cgroupversion={{.CgroupVersion}}' 2>&1 | head -1
echo "## java"; java -version 2>&1 | grep -v "Picked up"
echo "## python"; python3 --version; /usr/bin/python3.12 --version 2>&1; uv --version 2>&1
echo "## node / go"; node --version 2>&1; go version 2>&1
echo "## limits"; sysctl -n vm.max_map_count fs.inotify.max_user_watches fs.inotify.max_user_instances 2>/dev/null | paste -sd' '; echo "nofile=$(ulimit -n)"
echo "## network (HTTP status per endpoint)"
for u in https://repo1.maven.org/maven2/ https://maven-central.storage-download.googleapis.com/maven2/ https://pypi.org/simple/ https://downloads.apache.org/ https://registry-1.docker.io/v2/ https://quay.io/v2/ https://ghcr.io/v2/ https://registry.k8s.io/v2/ https://api.github.com/repos/strimzi/strimzi-kafka-operator https://github.com/kubernetes-sigs/kind/releases https://raw.githubusercontent.com/kubernetes-sigs/kind/main/README.md https://download.valkey.io/ https://builds.clickhouse.com/ https://packages.clickhouse.com/; do
  printf "%s %s\n" "$(curl -s -o /dev/null -w '%{http_code}' --max-time 20 "$u")" "$u"; done
echo "## maven central edge flakiness (10 GETs of the same jar)"
P=org/apache/flink/flink-json/2.3.0/flink-json-2.3.0.jar
for m in https://repo1.maven.org/maven2 https://maven-central.storage-download.googleapis.com/maven2; do ok=0; for i in $(seq 1 10); do [ "$(curl -sL -o /dev/null -w '%{http_code}' --max-time 20 $m/$P)" = 200 ] && ok=$((ok+1)); done; echo "$ok/10 ok $m"; done
