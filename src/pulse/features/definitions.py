"""Load the feature definitions: the same YAML the Flink feature jobs bundle (ADR 0025)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

FEATURES_DIR = Path(__file__).resolve().parents[3] / "config" / "features"
_DURATION = re.compile(r"(\d+)(ms|s|m|h|d)")
_UNIT_MS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}


def millis(text: str) -> int:
    """'250ms', '7m', '5h30m', '30d' -> milliseconds (the Java FeatureSet.millis rules)."""
    t = text.strip()
    total, end = 0, 0
    for m in _DURATION.finditer(t):
        if m.start() != end:
            raise ValueError(f"bad duration: {text}")
        total += int(m.group(1)) * _UNIT_MS[m.group(2)]
        end = m.end()
    if end == 0 or end != len(t):
        raise ValueError(f"bad duration: {text}")
    return total


@dataclass(frozen=True)
class Visibility:
    rank: int
    lag_ms: int


@dataclass(frozen=True)
class Feature:
    name: str
    version: int
    entity: str
    agg: str
    source: str | None = None
    where: dict[str, str] = field(default_factory=dict)
    numerator: dict[str, str] = field(default_factory=dict)
    codes: dict[str, int] = field(default_factory=dict)
    of: tuple[str, ...] = ()
    window_ms: int = 0  # 0 = unbounded: everything visible with event time < t
    field: str | None = None
    scale: float = 1.0
    exact: bool = True
    tolerance_rank_error: float = 0.0


@dataclass(frozen=True)
class WindowDef:
    name: str
    version: int
    source: str
    key: tuple[str, ...]
    kind: str
    value: str
    allowed_lateness_ms: int
    where: dict[str, str] = field(default_factory=dict)
    numerator: dict[str, str] = field(default_factory=dict)
    salt: int = 0
    size_ms: int = 0
    slide_ms: int = 0
    gap_ms: int = 0
    field: str | None = None

    def offset_ms(self, tz_offset_ms: int) -> int:
        step = self.slide_ms if self.kind == "sliding" else self.size_ms
        return tz_offset_ms % step if step > 0 else 0


@dataclass(frozen=True)
class FeatureSet:
    name: str
    version: int
    visibility: dict[str, Visibility]
    lookback_slack_ms: int
    timezone_offset_ms: int
    features: tuple[Feature, ...]
    windows: tuple[WindowDef, ...]
    event_bound_ms: int
    correction_horizon_ms: int

    @property
    def id(self) -> str:
        return f"{self.name}@{self.version}"

    def feature(self, name: str) -> Feature:
        return next(f for f in self.features if f.name == name)

    def window(self, name: str) -> WindowDef:
        return next(w for w in self.windows if w.name == name)


def _strs(d: Any) -> dict[str, str]:
    return {str(k): str(v) for k, v in (d or {}).items()}


def _feature(n: dict[str, Any]) -> Feature:
    return Feature(
        name=n["name"],
        version=int(n.get("version", 1)),
        entity=n["entity"],
        agg=n["agg"],
        source=n.get("source"),
        where=_strs(n.get("where")),
        numerator=_strs(n.get("numerator")),
        codes={str(k): int(v) for k, v in (n.get("codes") or {}).items()},
        of=tuple(n.get("of") or ()),
        window_ms=millis(n["window"]) if "window" in n else 0,
        field=n.get("field"),
        scale=float(n.get("scale", 1.0)),
        exact=bool(n.get("exact", True)),
        tolerance_rank_error=float((n.get("sketch") or {}).get("tolerance_rank_error", 0.0)),
    )


def load(path: Path | None = None) -> FeatureSet:
    raw = yaml.safe_load((path or FEATURES_DIR / "core.yaml").read_text())
    feats = [_feature(n) for n in raw["features"]]
    wins = []
    for n in raw.get("windows") or []:
        w = n["window"]
        wins.append(
            WindowDef(
                name=n["name"],
                version=int(n.get("version", 1)),
                source=n["source"],
                key=tuple(n["key"]),
                kind=w["kind"],
                value=n["value"],
                allowed_lateness_ms=millis(n.get("allowed_lateness", "0ms")),
                where=_strs(n.get("where")),
                numerator=_strs(n.get("numerator")),
                salt=int(n.get("salt", 0)),
                size_ms=millis(w["size"]) if "size" in w else 0,
                slide_ms=millis(w["slide"]) if "slide" in w else 0,
                gap_ms=millis(w["gap"]) if "gap" in w else 0,
                field=n.get("field"),
            )
        )
    vis = {t: Visibility(int(v["rank"]), millis(str(v["lag"]))) for t, v in raw["visibility"].items()}
    return FeatureSet(
        name=raw["feature_set"],
        version=int(raw["version"]),
        visibility=vis,
        lookback_slack_ms=millis(raw.get("lookback_slack", "0ms")),
        timezone_offset_ms=millis(raw.get("timezone_offset", "0ms")),
        features=tuple(feats),
        windows=tuple(wins),
        event_bound_ms=millis(raw["watermarks"]["event"]["bound"]),
        correction_horizon_ms=millis(raw["corrections"]["horizon"]),
    )
