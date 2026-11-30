"""Batch recomputation of the materialised window features (the B3 / S2 reference).

Flink's event-time assigners, re-implemented over a complete set of events: tumbling and sliding windows
with the IST offset, and session windows merged as Flink merges them (touching windows merge).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any

from pulse.features.definitions import FeatureSet, WindowDef


def _field(r: Mapping[str, Any], name: str) -> str | None:
    v = r.get(name)
    if isinstance(v, bool):
        return "true" if v else "false"
    return None if v is None else str(v)


def _matches(where: Mapping[str, str], r: Mapping[str, Any]) -> bool:
    return all(_field(r, k) == v for k, v in where.items())


def window_start(ts: int, offset: int, size: int) -> int:
    """TimeWindow.getWindowStartWithOffset."""
    return ts - ((ts - offset) % size)


def starts(w: WindowDef, tz_offset_ms: int, ts: int) -> list[int]:
    off = w.offset_ms(tz_offset_ms)
    if w.kind == "tumbling":
        return [window_start(ts, off, w.size_ms)]
    last = window_start(ts, off, w.slide_ms)
    out, s = [], last
    while s > ts - w.size_ms:
        out.append(s)
        s -= w.slide_ms
    return out


def event_time(source: str, r: Mapping[str, Any]) -> int:
    return int(r["decided_at"] if source == "decisions" else r["event_time"])


def value(w: WindowDef, r: Mapping[str, Any]) -> int:
    if w.value == "ratio":
        return 1 if _matches(w.numerator, r) else 0
    return 0 if w.field is None else int(r[w.field])


def batch(w: WindowDef, fs: FeatureSet, records: Iterable[Mapping[str, Any]]) -> dict[str, tuple[int, int]]:
    """'<feature>|<entity>[|<sub>]|<start>|<end>' -> (count, sum) for every window with at least one event."""
    by_key: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for r in records:
        if not _matches(w.where, r):
            continue
        ids = [_field(r, k) for k in w.key]
        if any(i is None for i in ids):
            continue
        by_key[w.name + "|" + "|".join(str(i) for i in ids)].append((event_time(w.source, r), value(w, r)))
    out: dict[str, tuple[int, int]] = {}
    for fk, evs in by_key.items():
        out.update(_sessions(w, fk, evs) if w.kind == "session" else _fixed(w, fs, fk, evs))
    return out


def _sessions(w: WindowDef, fk: str, evs: list[tuple[int, int]]) -> dict[str, tuple[int, int]]:
    """Flink's session merging: sorted by time, a window [t, t + gap) merges when it touches the current one."""
    out: dict[str, tuple[int, int]] = {}
    evs = sorted(evs)
    s, end, c, total = 0, 0, 0, 0
    for ts, v in evs:
        if c and ts <= end:
            end = max(end, ts + w.gap_ms)
        else:
            if c:
                out[f"{fk}|{s}|{end}"] = (c, total)
            s, end, c, total = ts, ts + w.gap_ms, 0, 0
        c += 1
        total += v
    if c:
        out[f"{fk}|{s}|{end}"] = (c, total)
    return out


def _fixed(w: WindowDef, fs: FeatureSet, fk: str, evs: list[tuple[int, int]]) -> dict[str, tuple[int, int]]:
    acc: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    for ts, v in evs:
        for st in starts(w, fs.timezone_offset_ms, ts):
            acc[st][0] += 1
            acc[st][1] += v
    return {f"{fk}|{st}|{st + w.size_ms}": (c, total) for st, (c, total) in acc.items()}


def latest(updates: Iterable[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """The latest revision per window, as a reader of the compacted features.updates sees it (retractions dropped)."""
    best: dict[str, Mapping[str, Any]] = {}
    for u in updates:
        k = f"{u['feature_key']}|{u['window_start']}|{u['window_end']}"
        if k not in best or best[k]["revision"] < u["revision"]:
            best[k] = u
    return {k: u for k, u in best.items() if u["count"] > 0}
