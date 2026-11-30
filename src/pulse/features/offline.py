"""The offline point-in-time reference for the request-time features (ADR 0029, S4/B4).

Given the records of preauth.validated, stay.events and decisions *with their Kafka coordinates* (ingest time =
LogAppendTime, partition, offset), compute every request's feature vector exactly as the Flink job defines it:
an input is visible to a request iff (ingest + lag, rank, partition, offset) sorts before the request's
(ingest, rank, partition, offset), and windows are trailing in event time. The arithmetic mirrors
flink/jobs/features/.../PitFeatures.java operation for operation (same IEEE-754 doubles), so exact features
must agree bit for bit. The approximate median is checked by rank error against the exact sorted values.
"""

from __future__ import annotations

import bisect
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from pulse.features.definitions import Feature, FeatureSet

ROOMS = ("GENERAL", "SEMI_PRIVATE", "PRIVATE", "SUITE", "ICU")
DAY_MS = 86_400_000.0
SRC = {"preauth.validated": 0, "stay.events": 1, "decisions": 2}


@dataclass(slots=True)
class Rec:
    """One input record in the visibility domain (the Python twin of In.java)."""

    src: int
    ingest: int
    partition: int
    offset: int
    visible_at: int
    rank: int
    event_time: int
    f: dict[str, Any]
    amount: int

    def field(self, name: str) -> str | None:
        v = self.f.get(name)
        if isinstance(v, bool):
            return "true" if v else "false"
        return None if v is None else str(v)

    def visible_to(self, q: Rec) -> bool:
        return (self.visible_at, self.rank, self.partition, self.offset) < (q.ingest, q.rank, q.partition, q.offset)

    def vis_key(self) -> tuple[int, int, int, int]:
        return (self.visible_at, self.rank, self.partition, self.offset)


def to_rec(topic: str, r: Mapping[str, Any], fs: FeatureSet) -> Rec:
    """A record read back from Kafka (pulse.replay.harness.read_all adds _timestamp/_partition/_offset)."""
    v = fs.visibility[topic]
    ingest = int(r["_timestamp"])
    if topic == "preauth.validated":
        et, amount = int(r["event_time"]), int(r["estimated_cost_paise"])
    elif topic == "stay.events":
        et, amount = int(r["event_time"]), int(r["amount_paise"])
    else:
        et, amount = int(r["decided_at"]), int(r.get("approved_amount_paise") or 0)
    return Rec(SRC[topic], ingest, int(r["_partition"]), int(r["_offset"]), ingest + v.lag_ms, v.rank, et, dict(r),
               amount)  # fmt: skip


def matches(where: Mapping[str, str], x: Rec) -> bool:
    return all(x.field(k) == v for k, v in where.items())


_SIMPLE_KEYS = {"member": "member_token", "admission": "admission_id", "hospital": "hospital_id",
                "phone_token": "contact_phone_token", "address_token": "contact_address_token"}  # fmt: skip
_PAIR_KEYS = {"hospital_procedure": ("hospital_id", "procedure_code"),
              "city_procedure": ("hospital_city", "procedure_code")}  # fmt: skip


def entity_key(entity: str, x: Rec) -> str | None:
    """The keyed operator an input belongs to (Routing.key in the Flink job)."""
    if entity in _SIMPLE_KEYS:
        v = x.f.get(_SIMPLE_KEYS[entity])
        return None if v is None else str(v)
    a, b = (x.f.get(k) for k in _PAIR_KEYS[entity])
    return None if a is None or b is None else f"{a}|{b}"


def entities(fs: FeatureSet) -> list[str]:
    out: list[str] = []
    for f in fs.features:
        if f.entity not in ("request", "derived") and f.entity not in out:
            out.append(f.entity)
    return out


def _in_window(f: Feature, x: Rec, t: int) -> bool:
    return x.event_time < t and (f.window_ms == 0 or x.event_time >= t - f.window_ms)


def _selected(f: Feature, x: Rec, t: int) -> bool:
    return f.source is not None and x.src == SRC[f.source] and matches(f.where, x) and _in_window(f, x, t)


def window_values(f: Feature, q: Rec, visible: Iterable[Rec]) -> list[Rec]:
    """The inputs a windowed feature of q aggregates (also used for the median tolerance check)."""
    return [x for x in visible if _selected(f, x, q.event_time)]


def eval_feature(f: Feature, q: Rec, visible: list[Rec]) -> float | None:  # noqa: PLR0911
    t = q.event_time
    if f.agg == "count":
        return float(sum(1 for x in visible if _selected(f, x, t)))
    if f.agg == "sum":
        assert f.field is not None
        return float(sum(x.amount for x in visible if _selected(f, x, t))) * f.scale
    if f.agg == "mean":
        sel = [x.amount for x in visible if _selected(f, x, t)]
        return None if not sel else sum(sel) / len(sel) * f.scale
    if f.agg == "ratio":
        den = [x for x in visible if _selected(f, x, t)]
        num = sum(1 for x in den if matches(f.numerator, x))
        return None if not den else num / len(den)
    if f.agg == "open_stays":
        open_: set[str] = set()
        discharged: set[str] = set()
        for x in visible:
            if x.src != 0 or x.event_time >= t:
                continue
            if x.f.get("request_type") == "DISCHARGE":
                discharged.add(x.f["admission_id"])
            elif (x.f.get("request_type") == "INITIAL" and _in_window(f, x, t)
                  and x.f["hospital_id"] != q.f["hospital_id"]):  # fmt: skip
                open_.add(x.f["admission_id"])
        return float(len(open_ - discharged))
    if f.agg == "distinct_others":
        me = q.f["member_token"]
        return float(len({x.f["member_token"] for x in visible if _selected(f, x, t) and x.f["member_token"] != me}))
    if f.agg == "median":
        return None  # approximate: the online value is checked by rank error (median_tolerance)
    raise ValueError(f"unknown aggregation {f.agg}")


def request_feature(f: Feature, q: Rec) -> float | None:  # noqa: PLR0911
    r = q.f
    if f.agg == "days_since":
        v = r.get(f.field or "")
        return None if v is None else (q.event_time - int(v)) / DAY_MS
    if f.agg == "field":
        return float(q.amount) * f.scale
    if f.agg == "code":
        c = f.codes.get(str(r.get(f.field or "")))
        return None if c is None else float(c)
    if f.agg == "room_over_cap":
        cap, room = r.get("room_cap"), r.get("room_category")
        if cap is None or room is None:
            return None
        if room == "ICU":
            return 0.0
        return 1.0 if ROOMS.index(room) > ROOMS.index(cap) else 0.0
    if f.agg == "si_ratio":
        si, used = r.get("sum_insured_paise"), r.get("si_utilised_paise")
        if not r.get("policy_found") or si is None or used is None:
            return None
        return q.amount / max(int(si) - int(used), 100)
    raise ValueError(f"unknown request aggregation {f.agg}")


def derived_feature(f: Feature, by_name: Mapping[str, float | None]) -> float | None:
    a, b = by_name.get(f.of[0]), by_name.get(f.of[1])
    if a is None or b is None or b == 0.0:
        return None
    if f.agg == "ratio_of":
        return a / b
    if f.agg == "deviation":
        return a / b - 1.0
    raise ValueError(f"unknown derived aggregation {f.agg}")


def dedupe_requests(validated: Iterable[Rec]) -> list[Rec]:
    """The first copy of each request_id (in partition order) wins, as in the Flink job."""
    first: dict[str, Rec] = {}
    for x in sorted(validated, key=lambda r: (r.partition, r.offset)):
        first.setdefault(x.f["request_id"], x)
    return list(first.values())


@dataclass
class Reference:
    vectors: dict[str, dict[str, float | None]]
    windows: dict[str, dict[str, list[int]]]  # request_id -> approximate feature -> exact sorted values (paise)


def _reach(fs: FeatureSet, ent: str) -> int | None:
    """How far back, in *event time*, an entity's windows can reach (None: unbounded, everything visible).

    Only a speed-up: an input with event time before t - w is in no window ending at t, whenever it was
    ingested. (Phase 7 lesson: an earlier version pruned in *visibility* order, assuming ingest >= event time
    - 5 min. That holds live, but not in a compressed replay whose simulated dates run past the wall clock,
    where records are ingested before their event time; it pruned real inputs and reported false skew.)"""
    defs = [f for f in fs.features if f.entity == ent]
    if any(f.window_ms == 0 or f.agg == "open_stays" for f in defs):
        return None
    return max(f.window_ms for f in defs)


class _EventTimeIndex:
    """Per (entity, key): the visible inputs so far, kept sorted by event time (requests come in visibility
    order, so the visible prefix of each group only grows)."""

    def __init__(self) -> None:
        self.inserted: dict[tuple[str, str], int] = defaultdict(int)
        self.by_time: dict[tuple[str, str], tuple[list[tuple[int, int]], list[Rec]]] = {}

    def since(self, gid: tuple[str, str], group: list[Rec], cut: int, t_min: int) -> list[Rec]:
        tk, recs = self.by_time.setdefault(gid, ([], []))
        for i in range(self.inserted[gid], cut):
            pos = bisect.bisect_left(tk, (group[i].event_time, i))
            tk.insert(pos, (group[i].event_time, i))
            recs.insert(pos, group[i])
        self.inserted[gid] = max(self.inserted[gid], cut)
        return recs[bisect.bisect_left(tk, (t_min, -1)) :]


def compute(fs: FeatureSet, validated: list[Rec], stays: list[Rec], decisions: list[Rec]) -> Reference:
    """Every request's vector. Requests are evaluated in visibility order; per entity key, the inputs visible so
    far are kept sorted by event time, so a window is a slice (the result does not depend on the order of the
    inputs inside it: every aggregation is a count, an integer sum, a set or a sorted list)."""
    requests = dedupe_requests(validated)
    groups: dict[str, dict[str, list[Rec]]] = {}
    for ent in entities(fs):
        defs = [f for f in fs.features if f.entity == ent]
        g: dict[str, list[Rec]] = defaultdict(list)
        for x in [*requests, *stays, *decisions]:
            if any(f.source is not None and SRC[f.source] == x.src and matches(f.where, x) for f in defs):
                k = entity_key(ent, x)
                if k is not None:
                    g[k].append(x)
        for lst in g.values():
            lst.sort(key=Rec.vis_key)
        groups[ent] = g
    keys = {ent: {k: [x.vis_key() for x in lst] for k, lst in g.items()} for ent, g in groups.items()}
    reach = {ent: _reach(fs, ent) for ent in entities(fs)}
    window = _EventTimeIndex()
    vectors: dict[str, dict[str, float | None]] = {}
    sketches: dict[str, dict[str, list[int]]] = {}
    for q in sorted(requests, key=lambda r: (r.ingest, r.rank, r.partition, r.offset)):
        by_name: dict[str, float | None] = {}
        approx: dict[str, list[int]] = {}
        for ent in entities(fs):
            k = entity_key(ent, q)
            group = groups[ent].get(k, []) if k is not None else []
            gk = keys[ent].get(k, []) if k is not None else []
            cut = bisect.bisect_left(gk, (q.ingest, q.rank, q.partition, q.offset))  # visible: a prefix
            r = reach[ent]
            visible = group[:cut] if r is None or k is None else window.since((ent, k), group, cut, q.event_time - r)
            for f in fs.features:
                if f.entity != ent:
                    continue
                by_name[f.name] = eval_feature(f, q, visible)
                if f.agg == "median":
                    approx[f.name] = sorted(x.amount for x in window_values(f, q, visible))
        for f in fs.features:
            if f.entity == "request":
                by_name[f.name] = request_feature(f, q)
        vectors[q.f["request_id"]] = by_name
        sketches[q.f["request_id"]] = approx
    return Reference(vectors, sketches)


def median_within_tolerance(online: float | None, exact_paise: list[int], scale: float, eps: float) -> bool:
    """The online (sketch) median lies between the exact (0.5 - eps) and (0.5 + eps) quantiles (ADR 0001 C6)."""
    if not exact_paise:
        return online is None
    if online is None:
        return False
    n = len(exact_paise)
    lo = exact_paise[max(math.floor((0.5 - eps) * (n - 1)), 0)] * scale
    hi = exact_paise[min(math.ceil((0.5 + eps) * (n - 1)), n - 1)] * scale
    return lo - 1e-9 <= online <= hi + 1e-9
