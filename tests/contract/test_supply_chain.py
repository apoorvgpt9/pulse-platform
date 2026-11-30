"""Contract: every downloaded artifact is pinned by SHA-256, and every image is listed (rules 7 and 14)."""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_every_artifact_is_pinned() -> None:
    lock = json.loads((ROOT / "tools.lock.json").read_text())
    for name, spec in lock["artifacts"].items():
        assert re.fullmatch(r"[0-9a-f]{64}", spec.get("sha256", "")), f"{name} has no sha256 pin"
        assert spec["url"].startswith("https://"), f"{name} is not fetched over HTTPS"
        assert spec["version"], name


def test_images_are_pinned_to_versions_not_latest() -> None:
    lines = [ln.split("#")[0].strip() for ln in (ROOT / "infra" / "images.txt").read_text().splitlines()]
    images = [ln.split()[0] for ln in lines if ln]
    assert len(images) >= 30
    for img in images:
        tag = img.rsplit(":", 1)[-1]
        assert ":" in img and tag not in {"latest", "main", "master"}, img


def test_gradle_wrapper_distribution_is_checksummed() -> None:
    props = (ROOT / "flink" / "gradle" / "wrapper" / "gradle-wrapper.properties").read_text()
    assert re.search(r"^distributionSha256Sum=[0-9a-f]{64}$", props, re.M)
