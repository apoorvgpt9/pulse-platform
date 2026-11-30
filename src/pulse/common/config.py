"""Profile configuration: one code path, endpoints chosen by PULSE_PROFILE=local|kind|dr (PLAN.md §3)."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

PROFILES = Path(__file__).resolve().parents[3] / "config" / "profiles"


@lru_cache(maxsize=4)
def profile(name: str | None = None) -> dict[str, Any]:
    name = name or os.environ.get("PULSE_PROFILE", "local")
    data: dict[str, Any] = yaml.safe_load((PROFILES / f"{name}.yaml").read_text())
    # environment overrides, e.g. PULSE_KAFKA__BOOTSTRAP=host:9092
    for k, v in os.environ.items():
        if k.startswith("PULSE_") and "__" in k:
            section, key = k[6:].lower().split("__", 1)
            data.setdefault(section, {})[key] = v
    return data
