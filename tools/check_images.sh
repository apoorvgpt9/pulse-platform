#!/usr/bin/env bash
# PLAN.md rule 14: check that every image exists before we depend on it.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/docs/_generated/images-check.txt"
ok=0; bad=0
{
  echo "# docker manifest inspect, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  grep -vE '^\s*(#|$)' "$ROOT/infra/images.txt" | awk '{print $1}' | while read -r img; do
    if out=$(timeout 60 docker manifest inspect "$img" 2>&1); then
      archs=$(echo "$out" | python3 -c "import json,sys; d=json.load(sys.stdin); m=d.get('manifests'); print(','.join(sorted({x['platform']['architecture'] for x in m if x.get('platform',{}).get('architecture')!='unknown'})) if m else 'single')" 2>/dev/null)
      echo "OK      $img  [$archs]"
    else
      echo "MISSING $img  ($(echo "$out" | head -1 | cut -c1-120))"
    fi
  done
} > "$OUT"
cat "$OUT"
grep -q "^MISSING" "$OUT" && exit 1 || exit 0
