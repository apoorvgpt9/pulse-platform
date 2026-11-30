#!/usr/bin/env python3
"""Wait until every Argo CD Application is Synced and Healthy (or report which are not)."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def apps() -> list[dict[str, str]]:
    out = subprocess.run([str(ROOT / ".tools/kubectl/kubectl"), "-n", "argocd", "get", "applications", "-o", "json"],
                         capture_output=True, text=True, check=True,
                         env={**os.environ, "KUBECONFIG": str(ROOT / ".data/kubeconfig")}).stdout  # fmt: skip
    return [{"name": a["metadata"]["name"], "sync": a.get("status", {}).get("sync", {}).get("status", "?"),
             "health": a.get("status", {}).get("health", {}).get("status", "?")}
            for a in json.loads(out)["items"]]  # fmt: skip


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeout", type=float, default=1800)
    args = ap.parse_args()
    t0 = time.monotonic()
    last = ""
    while True:
        state = apps()
        pending = [a for a in state if not (a["sync"] == "Synced" and a["health"] == "Healthy")]
        line = ", ".join(f"{a['name']}={a['sync']}/{a['health']}" for a in pending) or "all Synced/Healthy"
        if line != last:
            print(f"[{time.monotonic() - t0:6.0f}s] {line}", flush=True)
            last = line
        if state and not pending:
            return 0
        if time.monotonic() - t0 > args.timeout:
            return 1
        time.sleep(10)


if __name__ == "__main__":
    sys.exit(main())
