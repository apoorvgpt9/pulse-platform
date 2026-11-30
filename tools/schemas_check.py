#!/usr/bin/env python3
"""The B5 gate: every schema version must be compatible with every earlier one (PLAN.md S6).

For each topic under schemas/avro/<topic>/v1..vN.avsc this replays the history into *ephemeral* registry
subjects and asks the registry, version by version, whether vK is compatible with v1..vK-1:

- BACKWARD_TRANSITIVE (the registry rule, PLAN.md §5): new readers can read all old data;
- FULL_TRANSITIVE (ADR 0001 C11): old readers can also read new data, needed because producers upgrade
  first and running consumers are never restarted (B5).

If the live subject ``<topic>-value`` exists in the registry, the newest version is also checked against
it. Uses ``POST /compatibility/subjects/{s}/versions`` (all versions), never ``/versions/latest``, which
only checks one version (spike 4). Exit status 1 if anything is incompatible.

    tools/schemas_check.py --registry http://localhost:8081/apis/ccompat/v7 [--root schemas/avro] [--topic t]
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from pathlib import Path
from typing import Any

import httpx

CT = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
ROOT = Path(__file__).resolve().parent.parent
LEVELS = ("BACKWARD_TRANSITIVE", "FULL_TRANSITIVE")


def versions(topic_dir: Path) -> list[tuple[int, dict[str, Any]]]:
    files = sorted(topic_dir.glob("v*.avsc"), key=lambda p: int(p.stem[1:]))
    out = [(int(f.stem[1:]), json.loads(f.read_text())) for f in files]
    nums = [n for n, _ in out]
    if nums != list(range(1, len(nums) + 1)):
        raise SystemExit(f"{topic_dir.name}: versions must be contiguous from v1, found {nums}")
    return out


class Registry:
    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")
        self.http = httpx.Client(timeout=20)

    def set_level(self, subject: str, level: str) -> None:
        self.http.put(f"{self.url}/config/{subject}", json={"compatibility": level}, headers=CT).raise_for_status()

    def register(self, subject: str, schema: dict[str, Any]) -> httpx.Response:
        return self.http.post(
            f"{self.url}/subjects/{subject}/versions", json={"schema": json.dumps(schema)}, headers=CT
        )

    def compatible(self, subject: str, schema: dict[str, Any]) -> tuple[bool, list[str]]:
        r = self.http.post(
            f"{self.url}/compatibility/subjects/{subject}/versions?verbose=true",
            json={"schema": json.dumps(schema)},
            headers=CT,
        )
        if r.status_code == 404:
            return True, []
        r.raise_for_status()
        body = r.json()
        return bool(body.get("is_compatible")), [str(m) for m in body.get("messages") or []]

    def exists(self, subject: str) -> bool:
        return self.http.get(f"{self.url}/subjects/{subject}/versions").status_code == 200

    def delete(self, subject: str) -> None:
        self.http.delete(f"{self.url}/subjects/{subject}")
        self.http.delete(f"{self.url}/subjects/{subject}?permanent=true")


def check_topic(reg: Registry, topic: str, history: list[tuple[int, dict[str, Any]]], run: str) -> list[dict[str, Any]]:
    results = []
    for level in LEVELS:
        subject = f"ci.{run}.{level.lower()}.{topic}-value"
        try:
            reg.set_level(subject, level)
            for n, schema in history:
                ok, msgs = reg.compatible(subject, schema) if n > 1 else (True, [])
                results.append({"topic": topic, "version": n, "against": f"v1..v{n - 1}" if n > 1 else "-",
                                "level": level, "compatible": ok, "messages": msgs})  # fmt: skip
                if not ok:
                    break  # later versions would be checked against a history that should not exist
                r = reg.register(subject, schema)
                if r.status_code >= 400:
                    results.append({"topic": topic, "version": n, "against": "register", "level": level,
                                    "compatible": False, "messages": [r.text[:300]]})  # fmt: skip
                    break
        finally:
            reg.delete(subject)
    live = f"{topic}-value"
    if reg.exists(live):
        n, schema = history[-1]
        ok, msgs = reg.compatible(live, schema)
        results.append({"topic": topic, "version": n, "against": "live subject", "level": "registry setting",
                        "compatible": ok, "messages": msgs})  # fmt: skip
    return results


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--registry", required=True)
    ap.add_argument("--root", type=Path, default=ROOT / "schemas" / "avro")
    ap.add_argument("--topic", action="append", help="limit to these topics")
    ap.add_argument("--json", type=Path, help="write the results here")
    args = ap.parse_args(argv)
    reg = Registry(args.registry)
    run = uuid.uuid4().hex[:8]
    all_results: list[dict[str, Any]] = []
    for d in sorted(p for p in args.root.iterdir() if p.is_dir()):
        if args.topic and d.name not in args.topic:
            continue
        all_results += check_topic(reg, d.name, versions(d), run)
    bad = [r for r in all_results if not r["compatible"]]
    for r in all_results:
        mark = "ok  " if r["compatible"] else "FAIL"
        print(f"{mark} {r['topic']:28s} v{r['version']:<3d} vs {r['against']:14s} {r['level']}")
        for m in r["messages"][:3]:
            print(f"       {m}")
    if args.json:
        args.json.write_text(json.dumps(all_results, indent=2) + "\n")
    print(f"\n{len(all_results) - len(bad)} checks passed, {len(bad)} failed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
