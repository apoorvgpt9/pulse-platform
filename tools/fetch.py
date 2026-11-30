#!/usr/bin/env python3
"""Download, verify and unpack the binaries PULSE needs, as pinned in tools.lock.json.

Every artifact is pinned by SHA-256 (PLAN.md rule 7). Where the upstream publishes its own checksum
(Apache .sha512, Gradle .sha256, kind/helm .sha256sum, ...), `--update-lock` also checks the download
against it before recording our SHA-256, so the lock is never "trust on first use" when it can be avoided.

Usage:
  tools/fetch.py                 # fetch everything in the lock (idempotent)
  tools/fetch.py kafka flink     # fetch selected artifacts
  tools/fetch.py --update-lock   # fill in missing sha256 values (after checking upstream checksums)
  tools/fetch.py --list
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import stat
import sys
import tarfile
import time
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCK = ROOT / "tools.lock.json"
TOOLS = ROOT / ".tools"
DOWNLOADS = TOOLS / "downloads"
# Some hosts reject Python's default User-Agent; send a generic one (no personal data).
USER_AGENT = "pulse-fetch/1.0 (+https://example.com/pulse)"


def _download(url: str, dest: Path, attempts: int = 5) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, attempts + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=120) as resp, tmp.open("wb") as fh:
                shutil.copyfileobj(resp, fh, length=1 << 20)
        except Exception as exc:  # network errors are retried with backoff
            if attempt == attempts:
                raise
            wait = 2**attempt
            print(f"  retry {attempt}/{attempts} for {url} in {wait}s ({exc})", file=sys.stderr)
            time.sleep(wait)
        else:
            tmp.replace(dest)
            return


def _sha(path: Path, algo: str) -> str:
    h = hashlib.new(algo)
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _upstream_checksum(spec: dict[str, str], path: Path) -> str:
    """Verify against the upstream-published checksum, if the lock names one. Returns a note."""
    url = spec.get("upstream_checksum_url")
    if not url:
        return "no upstream checksum published (sha256 recorded on first download)"
    algo = spec.get("upstream_checksum_algo", "sha256")
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as resp:
        text = resp.read().decode().strip()
    # Formats seen: "<hex>", "<hex>  <file>", "<file>: <HEX HEX ...>" (Apache gpg --print-md style), and
    # multi-artifact checksum files ("<hex>  <file>" per line), where we pick the line naming our file.
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if len(lines) > 1 and any(path.name in ln for ln in lines) and ":" not in lines[0].split()[0]:
        text = next(ln for ln in lines if ln.split()[-1].lstrip("*") == path.name)
    token = text.split()[0] if ":" not in text.split()[0] else "".join(text.split(":", 1)[1].split())
    expected = token.lower()
    actual = _sha(path, algo)
    if expected != actual:
        raise SystemExit(f"upstream {algo} mismatch for {path.name}: expected {expected}, got {actual}")
    return f"matches upstream {algo} ({url})"


def _unpack(archive: Path, dest: Path, kind: str, strip: int) -> None:
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    if kind == "file":
        target = dest / archive.name
        shutil.copy2(archive, target)
        target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        return
    staging = dest.with_name(dest.name + ".staging")
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir()
    if kind == "tgz":
        with tarfile.open(archive) as tf:
            tf.extractall(staging, filter="data")
    elif kind == "zip":
        with zipfile.ZipFile(archive) as zf:
            # zipfile strips absolute paths and ".." components itself; the archive's SHA-256 is pinned too.
            zf.extractall(staging)  # noqa: S202
    else:
        raise SystemExit(f"unknown unpack kind {kind}")
    src = staging
    for _ in range(strip):
        entries = list(src.iterdir())
        if len(entries) != 1 or not entries[0].is_dir():
            break
        src = entries[0]
    for entry in src.iterdir():
        shutil.move(str(entry), dest / entry.name)
    shutil.rmtree(staging)
    for p in dest.rglob("*"):  # zip loses exec bits; restore them for obvious binaries
        if p.is_file() and (p.parent.name == "bin" or p.suffix in {".sh", ""}) and os.access(p, os.R_OK):
            p.chmod(p.stat().st_mode | stat.S_IXUSR)


def fetch(name: str, spec: dict[str, str], update_lock: bool) -> bool:
    filename = spec.get("filename") or spec["url"].rsplit("/", 1)[-1].split("?")[0]
    archive = DOWNLOADS / filename
    marker = TOOLS / spec["dest"] / ".pulse-sha256"
    if marker.exists() and spec.get("sha256") and marker.read_text().strip() == spec["sha256"]:
        print(f"ok      {name} {spec['version']} (already unpacked)")
        return False
    if not archive.exists():
        print(f"fetch   {name} {spec['version']} <- {spec['url']}")
        _download(spec["url"], archive)
    actual = _sha(archive, "sha256")
    changed = False
    if spec.get("sha256"):
        if actual != spec["sha256"]:
            raise SystemExit(f"sha256 mismatch for {name}: lock {spec['sha256']} != {actual}")
    elif update_lock:
        note = _upstream_checksum(spec, archive)
        spec["sha256"] = actual
        spec["verified"] = note
        changed = True
        print(f"lock    {name} sha256={actual} ({note})")
    else:
        raise SystemExit(f"{name} has no sha256 in tools.lock.json; run tools/fetch.py --update-lock")
    _unpack(archive, TOOLS / spec["dest"], spec.get("unpack", "tgz"), int(spec.get("strip", 1)))
    marker.write_text(actual + "\n")
    print(f"unpack  {name} -> .tools/{spec['dest']}")
    return changed


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("names", nargs="*")
    ap.add_argument("--update-lock", action="store_true")
    ap.add_argument("--list", action="store_true")
    args = ap.parse_args()
    lock = json.loads(LOCK.read_text())
    arts: dict[str, dict[str, str]] = lock["artifacts"]
    if args.list:
        for n, s in arts.items():
            print(f"{n:28s} {s['version']:16s} {s.get('sha256', '<unpinned>')[:16]}  {s['url']}")
        return
    names = args.names or [n for n, s in arts.items() if s.get("default", True)]
    changed = False
    for n in names:
        if n not in arts:
            raise SystemExit(f"unknown artifact {n}; known: {', '.join(arts)}")
        changed |= fetch(n, arts[n], args.update_lock)
    if changed:
        LOCK.write_text(json.dumps(lock, indent=2) + "\n")
        print(f"updated {LOCK.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
