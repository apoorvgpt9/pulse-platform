#!/usr/bin/env bash
# Phase 18: verify the repository from a fresh clone (PLAN.md §13):
#   make setup, then make lint typecheck test, then make local-up demo-fast docs-check, then make local-down
# and write every command's real output (tail), exit status and duration to docs/VERIFICATION.md.
#
# The clone is of the committed HEAD (uncommitted changes are not in it). Pinned binaries are hard-linked from
# this checkout's .tools/ (no 3 GB re-download; `make setup` still checks every one against tools.lock.json's
# SHA-256 marker), Python packages come from uv's cache, Gradle's from ~/.gradle. Tier A must not be running in
# this checkout (same ports), nor the kind cluster (memory).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CLONE="$ROOT/.data/fresh/pulse-platform"
OUT="$ROOT/docs/VERIFICATION.md"
LOGS="$ROOT/.data/fresh/logs"
rm -rf "$ROOT/.data/fresh" && mkdir -p "$LOGS"
git clone -q "$ROOT" "$CLONE"
COMMIT="$(git -C "$CLONE" rev-parse --short HEAD)"
cp -al "$ROOT/.tools" "$CLONE/.tools"
rm -rf "$CLONE/.tools/terraform-plugins"   # not needed by these targets
cd "$CLONE"

declare -a RESULTS=()
step() {  # step <name> <make targets...>
  local name="$1"; shift
  local t0=$SECONDS
  echo "== $name: make $*" >&2
  make "$@" > "$LOGS/$name.log" 2>&1
  local rc=$?
  RESULTS+=("$name|make $*|$rc|$((SECONDS - t0))")
  echo "   exit $rc after $((SECONDS - t0)) s" >&2
  return $rc
}

step setup setup
step lint lint
step typecheck typecheck
step test test
step local-up local-up
step demo-fast demo-fast
step docs-check docs-check
step local-down local-down

{
  echo "# Verification from a fresh clone"
  echo
  echo "> **In one sentence:** the commands PLAN.md §13 names, run from a fresh clone of commit \`$COMMIT\` on $(date -u +%Y-%m-%d) by \`tools/verify_fresh_clone.sh\`, with their real exit status, duration and the end of their output."
  echo
  echo "Machine: $(nproc) vCPU, $(free -g | awk '/Mem:/{print $2}') GB RAM ($(uname -sr)). Pinned binaries were hard-linked from the working checkout and checked against their SHA-256 markers by \`make setup\`; Python and Gradle dependencies came from local caches."
  echo
  echo "| Step | Command | Exit | Seconds |"
  echo "|---|---|---|---|"
  for r in "${RESULTS[@]}"; do IFS='|' read -r n c rc s <<< "$r"; echo "| $n | \`$c\` | $rc | $s |"; done
  echo
  for r in "${RESULTS[@]}"; do
    IFS='|' read -r n c rc s <<< "$r"
    echo "## $n: \`$c\` (exit $rc, ${s} s)"
    echo
    echo '```text'
    grep -v -E "^Picked up (JAVA_TOOL_OPTIONS|_JAVA_OPTIONS)" "$LOGS/$n.log" | tail -n 25
    echo '```'
    echo
  done
  if [ -f "$CLONE/docs/_generated/demo/summary.md" ]; then
    echo "## demo-fast stages (docs/_generated/demo/summary.md of the clone)"
    echo
    tail -n +3 "$CLONE/docs/_generated/demo/summary.md"
  fi
} > "$OUT"
# the clone's demo evidence, for the record
rm -rf "$ROOT/docs/_generated/demo" && cp -r "$CLONE/docs/_generated/demo" "$ROOT/docs/_generated/demo" 2>/dev/null || true
echo "wrote $OUT"
