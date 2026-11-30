"""S6 / B5's CI gate: a compatible v2 passes, a breaking v3 fails (needs a registry: Tier A or the CI job)."""

from __future__ import annotations

import importlib.util
import os
import shutil
from pathlib import Path
from types import ModuleType

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
FIX = Path(__file__).parent / "fixtures" / "b5"
REGISTRY = os.environ.get("PULSE_REGISTRY_URL", "http://localhost:8081/apis/ccompat/v7")
pytestmark = pytest.mark.integration


def _tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("schemas_check", ROOT / "tools" / "schemas_check.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def registry() -> str:
    try:
        httpx.get(f"{REGISTRY}/subjects", timeout=3).raise_for_status()
    except httpx.HTTPError as exc:
        pytest.skip(f"no registry at {REGISTRY}: {exc}")
    return REGISTRY


def _tree(tmp: Path, *extra: str) -> Path:
    root = tmp / "schemas"
    d = root / "preauth.requested"
    d.mkdir(parents=True)
    shutil.copy(ROOT / "schemas" / "avro" / "preauth.requested" / "v1.avsc", d / "v1.avsc")
    for i, name in enumerate(extra, start=2):
        shutil.copy(FIX / name, d / f"v{i}.avsc")
    return root


def test_compatible_v2_passes(registry: str, tmp_path: Path) -> None:
    root = _tree(tmp_path, "preauth.requested.v2.avsc")
    assert _tool().main(["--registry", registry, "--root", str(root)]) == 0


def test_breaking_v3_fails_the_gate(registry: str, tmp_path: Path) -> None:
    root = _tree(tmp_path, "preauth.requested.v2.avsc", "preauth.requested.v3-breaking.avsc")
    assert _tool().main(["--registry", registry, "--root", str(root)]) == 1
